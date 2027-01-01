"""File layout and stable serialization of generated fixtures.

Serialization rules (architecture sections 12 and 15):

* UTF-8, ``\\n`` line endings, fields in contract order.
* Timestamps: UTC ISO 8601 with microseconds and ``Z``, e.g.
  ``2026-12-01T09:00:00.123456Z``. Dates: ``YYYY-MM-DD``.
* Nulls: an empty CSV field; JSON ``null``. No generated text is empty, so an
  empty CSV field always means null.
* CSV: header row, minimal quoting. JSON Lines: one compact object per line,
  keys in contract order, non-ASCII text kept as is.
"""

from __future__ import annotations

import csv
import hashlib
import json
from collections.abc import Iterable
from datetime import date, datetime
from pathlib import Path
from typing import IO, Any

from data_generator.common import format_timestamp
from data_generator.dms import DOCUMENT_FIELDS, VERSION_FIELDS
from data_generator.ems import DEPARTMENT_FIELDS, EMPLOYEE_FIELDS
from data_generator.rms import RECORD_FIELDS
from data_generator.wms import ACTIVITY_FIELDS

# Dataset -> (source system folder, file name, fields).
DATASET_FILES: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "departments": ("ems", "departments.csv", DEPARTMENT_FIELDS),
    "employees": ("ems", "employees.csv", EMPLOYEE_FIELDS),
    "documents": ("dms", "documents.jsonl", DOCUMENT_FIELDS),
    "document_versions": ("dms", "document_versions.jsonl", VERSION_FIELDS),
    "records": ("rms", "records.jsonl", RECORD_FIELDS),
    "document_activities": ("wms", "document_activities.jsonl", ACTIVITY_FIELDS),
}

# Folders inside one profile's output directory. Expected answers live apart
# from every source folder (architecture sections 4 and 10).
CLEAN_DIR = "clean"
FAULTY_DIR = "faulty"
TEST_EXTRACTS_DIR = "test_extracts"
EXPECTED_DIR = "expected"
SUMMARY_FILE = "generation_summary.json"
FIXTURE_FORMAT_VERSION = 1


def dataset_path(variant_dir: Path, dataset: str) -> Path:
    system, file_name, _ = DATASET_FILES[dataset]
    return variant_dir / system / file_name


def to_json_value(value: Any) -> Any:
    """Convert a generated value to its JSON representation."""
    if isinstance(value, datetime):  # check before date: datetime is a date
        return format_timestamp(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {key: to_json_value(item) for key, item in value.items()}
    return value


def to_csv_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    converted = to_json_value(value)
    return converted if isinstance(converted, str) else str(converted)


def json_line(row: dict[str, Any]) -> str:
    """One JSON Lines row. Used for fresh and modified rows alike."""
    return json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n"


class DatasetWriter:
    """Append rows of one dataset to its CSV or JSON Lines file, chunk by chunk."""

    def __init__(self, path: Path, fields: tuple[str, ...]) -> None:
        self.path = path
        self.fields = fields
        self.rows_written = 0
        self.is_csv = path.suffix == ".csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        # newline="" lets the csv module and this class control line endings.
        self._file: IO[str] = path.open("x", encoding="utf-8", newline="")
        self._csv = csv.writer(self._file, lineterminator="\n") if self.is_csv else None
        if self._csv is not None:
            self._csv.writerow(fields)

    def write_rows(self, rows: Iterable[dict[str, Any]]) -> None:
        for row in rows:
            ordered = {field: row[field] for field in self.fields}
            if self._csv is not None:
                self._csv.writerow([to_csv_value(value) for value in ordered.values()])
            else:
                self._file.write(json_line(to_json_value(ordered)))
            self.rows_written += 1

    def close(self) -> None:
        self._file.close()

    def __enter__(self) -> DatasetWriter:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()


def write_dataset(
    variant_dir: Path, dataset: str, rows: Iterable[dict[str, Any]]
) -> Path:
    path = dataset_path(variant_dir, dataset)
    with DatasetWriter(path, DATASET_FILES[dataset][2]) as writer:
        writer.write_rows(rows)
    return path


def write_json(path: Path, content: Any) -> None:
    """Write a small JSON document (expected answers, summaries) stably."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8", newline="") as file:
        json.dump(to_json_value(content), file, ensure_ascii=False, indent=2)
        file.write("\n")


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for block in iter(lambda: file.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def count_rows(path: Path) -> int | None:
    """Count data rows: CSV with a parser (header excluded), JSON Lines by line."""
    if path.suffix == ".csv":
        with path.open(encoding="utf-8", newline="") as file:
            return sum(1 for _ in csv.reader(file)) - 1
    if path.suffix == ".jsonl":
        with path.open(encoding="utf-8") as file:
            return sum(1 for line in file if line.strip())
    return None


def describe_files(root: Path) -> list[dict[str, Any]]:
    """Path, size, row count and SHA-256 of every file below ``root``, sorted."""
    entries = []
    for path in sorted(p for p in root.rglob("*") if p.is_file()):
        entries.append(
            {
                "path": path.relative_to(root).as_posix(),
                "rows": count_rows(path),
                "bytes": path.stat().st_size,
                "sha256": file_sha256(path),
            }
        )
    return entries
