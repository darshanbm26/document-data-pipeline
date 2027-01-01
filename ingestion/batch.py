"""Batch identity, staging, checksums, manifest writing and publication.

Lifecycle of one extraction attempt (architecture sections 4 and 15):

1. A new ``run_id`` is created for the attempt. The ``batch_id`` names the
   delivery and never changes; an existing published batch is never
   overwritten.
2. Files are written to ``<output>/.staging/<batch_id>.<run_id>/``.
3. After every data file is complete, ``manifest.json`` is written last.
4. The staged batch is verified independently, then renamed to
   ``<output>/<batch_id>/`` in one step. A failed attempt deletes its staging
   folder, so no manifest is ever published for a failed or partial batch.
"""

from __future__ import annotations

import hashlib
import json
import re
import shutil
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any

from ingestion.contracts import DATASETS, MANIFEST_FILE, SCHEMA_VERSION

# Letters, digits, "-" and "_", starting with a letter or digit. This excludes
# ".", "..", hidden names, separators and anything that could leave the
# output folder.
BATCH_ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
RUN_ID_PATTERN = re.compile(r"[0-9a-f]{32}")
SHA256_PATTERN = re.compile(r"[0-9a-f]{64}")
STAGING_DIR = ".staging"
TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
BATCH_TIME_FORMAT = "%Y%m%dT%H%M%SZ"
BLOCK_SIZE = 1 << 20


class ExtractionError(RuntimeError):
    """An extraction attempt failed. Messages never contain credentials."""


class BatchExistsError(ExtractionError):
    """The batch ID is already published; batches are immutable."""


def validate_batch_id(batch_id: str) -> str:
    if not isinstance(batch_id, str) or not BATCH_ID_PATTERN.fullmatch(batch_id):
        raise ValueError(
            "Invalid batch ID: use 1 to 64 letters, digits, '-' or '_', "
            "starting with a letter or digit"
        )
    return batch_id


def new_run_id() -> str:
    return uuid.uuid4().hex


def utc_now() -> datetime:
    return datetime.now(UTC).replace(microsecond=0)


def format_utc(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(None):
        raise ValueError("Batch timestamps must be timezone-aware UTC")
    return value.strftime(TIMESTAMP_FORMAT)


def default_batch_id(profile: str, variant: str, as_of: datetime) -> str:
    """For example ``demo-20270101T101500Z`` or ``small-faulty-20270101T101500Z``."""
    stamp = as_of.strftime(BATCH_TIME_FORMAT)
    if profile == "demo":
        return validate_batch_id(f"demo-{stamp}")
    return validate_batch_id(f"{profile}-{variant}-{stamp}")


def file_sha256(path: Path) -> str:
    """Streaming SHA-256 of a file's bytes."""
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for block in iter(lambda: file.read(BLOCK_SIZE), b""):
            digest.update(block)
    return digest.hexdigest()


class HashingWriter:
    """Write bytes to a new file while counting and hashing them."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._digest = hashlib.sha256()
        self.bytes_written = 0
        # "x" never replaces an existing file.
        self._file: IO[bytes] = path.open("xb")

    def write(self, data: bytes) -> None:
        self._file.write(data)
        self._digest.update(data)
        self.bytes_written += len(data)

    @property
    def sha256(self) -> str:
        return self._digest.hexdigest()

    def close(self) -> None:
        self._file.close()

    def __enter__(self) -> HashingWriter:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()


@dataclass(frozen=True)
class FileEntry:
    """One manifest file entry."""

    dataset: str
    file: str
    source_system: str
    bytes: int
    row_count: int
    sha256: str

    def to_json(self) -> dict[str, Any]:
        return {
            "dataset": self.dataset,
            "file": self.file,
            "source_system": self.source_system,
            "bytes": self.bytes,
            "row_count": self.row_count,
            "sha256": self.sha256,
        }


def file_entry(dataset: str, path: Path, row_count: int, sha256: str) -> FileEntry:
    spec = DATASETS[dataset]
    return FileEntry(
        dataset=dataset,
        file=spec.file_name,
        source_system=spec.source_system,
        bytes=path.stat().st_size,
        row_count=row_count,
        sha256=sha256,
    )


def build_manifest(
    *,
    profile: str,
    mode: str,
    variant: str,
    batch_id: str,
    run_id: str,
    as_of: datetime,
    entries: Iterable[FileEntry],
) -> dict[str, Any]:
    """The manifest: no credentials, absolute paths or expected answers."""
    order = list(DATASETS)
    files = sorted(entries, key=lambda entry: order.index(entry.dataset))
    return {
        "schema_version": SCHEMA_VERSION,
        "batch_id": batch_id,
        "run_id": run_id,
        "profile": profile,
        "mode": mode,
        "variant": variant,
        "as_of_utc": format_utc(as_of),
        "files": [entry.to_json() for entry in files],
    }


def write_manifest(batch_dir: Path, manifest: dict[str, Any]) -> Path:
    """Write manifest.json last: through a temporary name, then renamed."""
    path = batch_dir / MANIFEST_FILE
    temporary = batch_dir / f".{MANIFEST_FILE}.tmp"
    with temporary.open("x", encoding="utf-8", newline="\n") as file:
        json.dump(manifest, file, ensure_ascii=False, indent=2)
        file.write("\n")
    temporary.rename(path)
    return path


class StagedBatch:
    """A private staging folder for one attempt, published by one rename."""

    def __init__(self, output_dir: Path, batch_id: str, run_id: str) -> None:
        self.batch_id = validate_batch_id(batch_id)
        self.run_id = run_id
        self.output_dir = output_dir
        self.final_dir = output_dir / self.batch_id
        self.path = output_dir / STAGING_DIR / f"{self.batch_id}.{run_id}"

    def create(self) -> Path:
        ensure_not_published(self.output_dir, self.batch_id)
        self.path.mkdir(parents=True, exist_ok=False)
        return self.path

    def publish(self) -> Path:
        # Checked again right before the rename: another attempt may have
        # published the same batch ID meanwhile.
        ensure_not_published(self.output_dir, self.batch_id)
        self.path.rename(self.final_dir)
        self._remove_empty_staging_root()
        return self.final_dir

    def discard(self) -> None:
        shutil.rmtree(self.path, ignore_errors=True)
        self._remove_empty_staging_root()

    def _remove_empty_staging_root(self) -> None:
        try:
            self.path.parent.rmdir()  # only succeeds when no other attempt uses it
        except OSError:
            pass


def ensure_not_published(output_dir: Path, batch_id: str) -> None:
    target = output_dir / batch_id
    if target.exists() or target.is_symlink():
        raise BatchExistsError(
            f"Batch {batch_id} already exists and is never overwritten; "
            "choose a new --batch-id"
        )
