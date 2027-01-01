"""Independent batch verification: manifest, files, sizes, checksums and counts.

Works only from the batch folder: no MySQL, RMS API or generator code is used,
so the same check can run after a manual transfer (architecture sections 4
and 15). Order of checks for each file:

1. The manifest entry is well formed, names a dataset the mode requires, and
   uses that dataset's fixed file name (no paths, so no traversal).
2. The file exists as a regular file (not a link) and has the recorded size.
3. The SHA-256 of the original bytes matches, before anything is parsed.
4. Records are counted independently: CSV with Python's csv module (header
   excluded, blank lines skipped), JSON Lines one object per line, Parquet
   from the file metadata after checking the schema.

Every problem found is reported; verification fails if there is at least one.
"""

from __future__ import annotations

import csv
import json
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.batch import (
    RUN_ID_PATTERN,
    SHA256_PATTERN,
    TIMESTAMP_FORMAT,
    file_sha256,
    validate_batch_id,
)
from ingestion.contracts import (
    CSV,
    DATASETS,
    DEMO_MODE,
    DEMO_VARIANTS,
    JSONL,
    MANIFEST_FILE,
    MODE_DATASETS,
    PARQUET,
    PROFILE_MODES,
    SCHEMA_VERSION,
    VARIANTS,
)

MANIFEST_KEYS = frozenset(
    {
        "schema_version",
        "batch_id",
        "run_id",
        "profile",
        "mode",
        "variant",
        "as_of_utc",
        "files",
    }
)
FILE_KEYS = frozenset(
    {"dataset", "file", "source_system", "bytes", "row_count", "sha256"}
)


@dataclass
class VerificationResult:
    batch_id: str
    errors: list[str] = field(default_factory=list)
    manifest: dict[str, Any] | None = None
    counted: dict[str, int] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not self.errors


def _is_count(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def count_csv_records(path: Path) -> int:
    with path.open(encoding="utf-8", newline="") as file:
        reader = csv.reader(file, strict=True)
        header = next(reader, None)
        if not header:
            raise ValueError("missing header row")
        return sum(1 for row in reader if row)


def count_jsonl_records(path: Path) -> int:
    count = 0
    with path.open("rb") as file:
        for number, line in enumerate(file, start=1):
            try:
                value = json.loads(line.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                raise ValueError(f"line {number} is not valid UTF-8 JSON") from None
            if not isinstance(value, dict):
                raise ValueError(f"line {number} is not a JSON object")
            count += 1
    return count


def count_parquet_records(path: Path, expected_schema: pa.Schema) -> int:
    parquet = pq.ParquetFile(path)
    if not parquet.schema_arrow.equals(expected_schema, check_metadata=False):
        raise ValueError("schema differs from the contract")
    return parquet.metadata.num_rows


def _count(path: Path, dataset: str) -> int:
    spec = DATASETS[dataset]
    if spec.file_format == CSV:
        return count_csv_records(path)
    if spec.file_format == JSONL:
        return count_jsonl_records(path)
    if spec.file_format == PARQUET:
        assert spec.arrow_schema is not None
        return count_parquet_records(path, spec.arrow_schema)
    raise ValueError(f"unknown format {spec.file_format}")  # pragma: no cover


def _check_header(manifest: dict[str, Any], batch_id: str, errors: list[str]) -> None:
    keys = set(manifest)
    if missing := sorted(MANIFEST_KEYS - keys):
        errors.append(f"manifest is missing keys: {', '.join(missing)}")
    if unexpected := sorted(keys - MANIFEST_KEYS):
        errors.append(f"manifest has unexpected keys: {', '.join(unexpected)}")
    if manifest.get("schema_version") != SCHEMA_VERSION:
        errors.append(f"schema_version must be {SCHEMA_VERSION}")
    if manifest.get("batch_id") != batch_id:
        errors.append("manifest batch_id does not match the batch folder")
    run_id = manifest.get("run_id")
    if not isinstance(run_id, str) or not RUN_ID_PATTERN.fullmatch(run_id):
        errors.append("run_id must be 32 lowercase hexadecimal characters")
    profile = manifest.get("profile")
    mode = manifest.get("mode")
    if profile not in PROFILE_MODES:
        errors.append("profile is not a known extraction profile")
    elif mode != PROFILE_MODES[profile]:
        errors.append(f"mode must be {PROFILE_MODES[profile]!r} for profile {profile}")
    allowed_variants = DEMO_VARIANTS if mode == DEMO_MODE else VARIANTS
    if manifest.get("variant") not in allowed_variants:
        errors.append("variant is not valid for this mode")
    as_of = manifest.get("as_of_utc")
    try:
        datetime.strptime(as_of, TIMESTAMP_FORMAT)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        errors.append("as_of_utc must be a UTC timestamp like 2027-01-01T10:15:00Z")


def _check_entry(
    entry: Any, index: int, batch_dir: Path, result: VerificationResult
) -> tuple[str, Path, int] | None:
    """Check one file entry's shape, name, size and checksum."""
    errors = result.errors
    where = f"files[{index}]"
    if not isinstance(entry, dict) or set(entry) != FILE_KEYS:
        errors.append(f"{where} must have exactly: {', '.join(sorted(FILE_KEYS))}")
        return None
    dataset, name = entry["dataset"], entry["file"]
    if dataset not in DATASETS:
        errors.append(f"{where} names an unknown dataset")
        return None
    spec = DATASETS[dataset]
    if name != spec.file_name:
        # Only the fixed names are accepted, so "../x", "/etc/x" or "a/b"
        # can never point outside the batch folder.
        errors.append(f"{dataset}: file must be {spec.file_name}")
        return None
    if entry["source_system"] != spec.source_system:
        errors.append(f"{dataset}: source_system must be {spec.source_system}")
    size, rows, digest = entry["bytes"], entry["row_count"], entry["sha256"]
    if not _is_count(size) or not _is_count(rows):
        errors.append(f"{dataset}: bytes and row_count must be integers >= 0")
        return None
    if not isinstance(digest, str) or not SHA256_PATTERN.fullmatch(digest):
        errors.append(f"{dataset}: sha256 must be 64 lowercase hexadecimal characters")
        return None

    path = batch_dir / name
    if path.is_symlink() or not path.is_file():
        errors.append(f"{dataset}: {name} is missing or not a regular file")
        return None
    actual_size = path.stat().st_size
    if actual_size != size:
        errors.append(
            f"{dataset}: {name} has {actual_size} bytes, manifest says {size}"
        )
        return None
    if file_sha256(path) != digest:
        errors.append(f"{dataset}: {name} SHA-256 does not match the manifest")
        return None
    return dataset, path, rows


def verify_batch_dir(batch_dir: Path, batch_id: str) -> VerificationResult:
    """Verify one batch folder. ``batch_id`` is what the manifest must declare."""
    result = VerificationResult(batch_id)
    errors = result.errors
    manifest_path = batch_dir / MANIFEST_FILE
    if batch_dir.is_symlink() or not batch_dir.is_dir():
        errors.append("batch folder not found")
        return result
    if manifest_path.is_symlink() or not manifest_path.is_file():
        errors.append("manifest.json not found: the batch is incomplete")
        return result
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (UnicodeDecodeError, ValueError):
        errors.append("manifest.json is not valid UTF-8 JSON")
        return result
    if not isinstance(manifest, dict):
        errors.append("manifest.json must contain a JSON object")
        return result
    result.manifest = manifest
    _check_header(manifest, batch_id, errors)

    files = manifest.get("files")
    if not isinstance(files, list):
        errors.append("files must be a list")
        return result
    mode = PROFILE_MODES.get(manifest.get("profile"))  # type: ignore[arg-type]
    required = MODE_DATASETS.get(mode, ()) if mode else ()

    listed = [e.get("dataset") for e in files if isinstance(e, dict)]
    duplicates = sorted({d for d in listed if listed.count(d) > 1 and d is not None})
    for dataset in duplicates:
        errors.append(f"{dataset}: listed more than once")
    if mode:
        for dataset in required:
            if dataset not in listed:
                errors.append(f"{dataset}: required for {mode} mode but not listed")
        for dataset in sorted({d for d in listed if d in DATASETS} - set(required)):
            errors.append(f"{dataset}: not expected in {mode} mode")

    verified: list[tuple[str, Path, int]] = []
    for index, entry in enumerate(files):
        if isinstance(entry, dict) and entry.get("dataset") in duplicates:
            continue
        checked = _check_entry(entry, index, batch_dir, result)
        if checked is not None:
            verified.append(checked)

    # Anything in the folder that the manifest does not describe is suspect.
    expected_names = {MANIFEST_FILE} | {
        entry.get("file") for entry in files if isinstance(entry, dict)
    }
    for path in sorted(batch_dir.iterdir()):
        if path.name not in expected_names:
            errors.append(f"unexpected file in batch: {path.name}")

    # Parse only files whose bytes matched their checksum.
    for dataset, path, rows in verified:
        try:
            counted = _count(path, dataset)
        except (OSError, UnicodeDecodeError, ValueError, csv.Error, pa.ArrowException):
            errors.append(f"{dataset}: {path.name} cannot be parsed")
            continue
        result.counted[dataset] = counted
        if counted != rows:
            errors.append(f"{dataset}: counted {counted} records, manifest says {rows}")
    return result


def verify_batch(output_dir: Path, batch_id: str) -> VerificationResult:
    """Verify ``<output_dir>/<batch_id>/``. Unsafe batch IDs are refused."""
    # The pattern also excludes the hidden .staging folder of unfinished attempts.
    validate_batch_id(batch_id)
    return verify_batch_dir(output_dir / batch_id, batch_id)
