"""EMS CSV and WMS JSON Lines extraction: byte-for-byte copies, then checks.

File-delivered sources are copied unchanged, so headers, leading zeroes,
empty (null) fields, quoting, nested JSON and duplicate events stay exactly as
delivered. The copy is hashed while it is written. Only structure is checked
here. Business rules belong to Silver (architecture sections 5 and 18).
"""

from __future__ import annotations

import csv
import json
import warnings
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from ingestion.batch import BLOCK_SIZE, ExtractionError, HashingWriter
from ingestion.contracts import DATASETS


@dataclass
class FileExtract:
    """Result of extracting one file-delivered dataset."""

    dataset: str
    path: Path
    row_count: int
    sha256: str
    # Values of the key columns used by the cross-source alignment check.
    keys: dict[str, set[str]] = field(default_factory=dict)


def _copy_with_hash(source: Path, target: Path) -> str:
    with source.open("rb") as reader, HashingWriter(target) as writer:
        for block in iter(lambda: reader.read(BLOCK_SIZE), b""):
            writer.write(block)
        return writer.sha256


def _require_source(source: Path, dataset: str) -> None:
    if not source.is_file():
        raise ExtractionError(
            f"Source file for {dataset} not found: {source.name} "
            f"(expected under {source.parent.parent.name}/{source.parent.name}/)"
        )


UTF8_BOM = b"\xef\xbb\xbf"


def _check_field_counts(path: Path, expected: int, file_name: str) -> None:
    """Every record must have exactly the header's number of fields.

    pandas silently pads short rows and can turn one extra field into an
    index column, so this structural check uses Python's csv module.
    """
    with path.open(encoding="utf-8", newline="") as file:
        reader = csv.reader(file, strict=True)
        next(reader, None)  # header, already checked
        for row in reader:
            if row and len(row) != expected:
                raise ExtractionError(
                    f"{file_name} record ending on line {reader.line_num} has "
                    f"{len(row)} fields, expected {expected}"
                )


def extract_csv(
    dataset: str, source: Path, target: Path, chunk_size: int
) -> FileExtract:
    """Copy one EMS CSV and check it with pandas.

    Every value is read as text with no null conversion, so the check never
    depends on type inference and empty (null) fields stay empty. Records are
    counted by the CSV parser, which handles quoted fields that span lines.
    """
    spec = DATASETS[dataset]
    _require_source(source, dataset)
    sha256 = _copy_with_hash(source, target)
    with target.open("rb") as file:
        if file.read(len(UTF8_BOM)) == UTF8_BOM:
            # pandas would hide a byte order mark; Spark would keep it in the
            # first column name. The contract is plain UTF-8 (section 15).
            raise ExtractionError(f"{spec.file_name} starts with a byte order mark")
    options = {
        "dtype": str,
        "keep_default_na": False,
        "na_filter": False,
        "index_col": False,
        "encoding": "utf-8",
        "encoding_errors": "strict",
        "on_bad_lines": "error",
    }
    key_column = spec.key
    keys: set[str] = set()
    rows = 0
    try:
        with warnings.catch_warnings():
            # A ParserWarning means pandas would drop or shift data.
            warnings.simplefilter("error", pd.errors.ParserWarning)
            header = tuple(pd.read_csv(target, nrows=0, **options).columns)
            if header != spec.fields:
                raise ExtractionError(
                    f"{spec.file_name} header does not match the {dataset} contract"
                )
            _check_field_counts(target, len(spec.fields), spec.file_name)
            for chunk in pd.read_csv(target, chunksize=chunk_size, **options):
                rows += len(chunk)
                keys.update(chunk[key_column])
    except (
        UnicodeDecodeError,
        csv.Error,
        pd.errors.ParserError,
        pd.errors.ParserWarning,
        pd.errors.EmptyDataError,
    ):
        # Parser messages can quote source content, so only the file is named.
        raise ExtractionError(
            f"{spec.file_name} is not a valid UTF-8 CSV file with a header row"
        ) from None
    return FileExtract(dataset, target, rows, sha256, {key_column: keys})


def iter_jsonl_objects(path: Path) -> Iterator[tuple[int, bytes, dict]]:
    """Yield (line number, raw line, parsed object) for a JSON Lines file."""
    with path.open("rb") as file:
        for number, line in enumerate(file, start=1):
            try:
                value = json.loads(line.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                raise ExtractionError(
                    f"{path.name} line {number} is not valid UTF-8 JSON"
                ) from None
            if not isinstance(value, dict):
                raise ExtractionError(f"{path.name} line {number} is not a JSON object")
            yield number, line, value


def extract_jsonl(dataset: str, source: Path, target: Path) -> FileExtract:
    """Copy one WMS JSON Lines file line by line, checking each line's structure.

    Each line must be one JSON object (section 15). Field values, nested
    ``details`` and repeated events are not judged or changed.
    """
    _require_source(source, dataset)
    document_ids: set[str] = set()
    rows = 0
    with HashingWriter(target) as writer:
        for _, line, value in iter_jsonl_objects(source):
            writer.write(line)
            rows += 1
            document_id = value.get("document_id")
            if isinstance(document_id, str):
                document_ids.add(document_id)
        sha256 = writer.sha256
    return FileExtract(dataset, target, rows, sha256, {"document_id": document_ids})
