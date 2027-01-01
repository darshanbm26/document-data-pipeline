"""Independent batch verification: every way a batch can be wrong is reported.

Batches are built once from generated fixtures in temporary folders, then
copied and tampered with. Verification needs no MySQL or RMS API.
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion.batch import file_sha256
from ingestion.contracts import MANIFEST_FILE
from ingestion.pipeline import ExtractionRequest, extract_batch
from ingestion.verify import verify_batch, verify_batch_dir
from tests.unit.ingestion_support import (
    SETTINGS,
    SMALL_SETTINGS,
    FakeConnector,
    api_client,
    tables_from_fixture,
)

AS_OF = datetime(2027, 1, 1, 10, 15, tzinfo=UTC)


@pytest.fixture(scope="module")
def demo_batch(demo_dir: Path, tmp_path_factory: pytest.TempPathFactory) -> Path:
    result = extract_batch(
        ExtractionRequest(
            profile="demo",
            output_dir=tmp_path_factory.mktemp("demo-batch"),
            source_dir=demo_dir.parent,
            batch_id="demo-batch",
        ),
        mysql_settings=SETTINGS,
        mysql_connect=FakeConnector(tables_from_fixture(demo_dir / "clean")),
        clock=lambda: AS_OF,
    )
    return result.batch_dir


@pytest.fixture(scope="module")
def full_batch(small_dir: Path, tmp_path_factory: pytest.TempPathFactory) -> Path:
    records = small_dir / "faulty" / "rms" / "records.jsonl"
    with api_client(records, "small", "faulty") as client:
        result = extract_batch(
            ExtractionRequest(
                profile="small",
                variant="faulty",
                output_dir=tmp_path_factory.mktemp("full-batch"),
                source_dir=small_dir.parent,
                batch_id="full-batch",
            ),
            mysql_settings=SMALL_SETTINGS,
            mysql_connect=FakeConnector(tables_from_fixture(small_dir / "faulty")),
            records_client=client,
            clock=lambda: AS_OF,
        )
    return result.batch_dir


@pytest.fixture
def copy_of(tmp_path: Path) -> Callable[[Path], Path]:
    def copy(batch: Path) -> Path:
        target = tmp_path / batch.name
        shutil.copytree(batch, target)
        return target

    return copy


def read_manifest(batch: Path) -> dict:
    return json.loads((batch / MANIFEST_FILE).read_text("utf-8"))


def write_manifest(batch: Path, manifest: dict) -> None:
    (batch / MANIFEST_FILE).write_text(json.dumps(manifest, indent=2), "utf-8")


def entry(manifest: dict, dataset: str) -> dict:
    return next(e for e in manifest["files"] if e["dataset"] == dataset)


def errors_of(batch: Path) -> list[str]:
    return verify_batch_dir(batch, batch.name).errors


def rehash(batch: Path, dataset: str) -> None:
    """Make the manifest agree with a changed file's bytes (but not its count)."""
    manifest = read_manifest(batch)
    item = entry(manifest, dataset)
    path = batch / item["file"]
    item["bytes"] = path.stat().st_size
    item["sha256"] = file_sha256(path)
    write_manifest(batch, manifest)


# --- Valid batches ---------------------------------------------------------------


def test_demo_and_full_batches_verify(demo_batch: Path, full_batch: Path) -> None:
    demo = verify_batch(demo_batch.parent, "demo-batch")
    assert demo.ok, demo.errors
    assert demo.counted == {"departments": 2, "employees": 3, "documents": 4}
    full = verify_batch(full_batch.parent, "full-batch")
    assert full.ok, full.errors
    assert full.counted == {
        "departments": 10,
        "employees": 100,
        "documents": 1000,
        "document_versions": 2499,
        "records": 1000,
        "document_activities": 5001,
    }


def test_verification_works_after_copying_the_batch(full_batch: Path, copy_of) -> None:
    # Like a manual transfer: only the files travel.
    assert errors_of(copy_of(full_batch)) == []


# --- Files ---------------------------------------------------------------------


def test_missing_manifest_means_incomplete(demo_batch: Path, copy_of) -> None:
    batch = copy_of(demo_batch)
    (batch / MANIFEST_FILE).unlink()
    assert errors_of(batch) == ["manifest.json not found: the batch is incomplete"]


def test_missing_batch_folder(tmp_path: Path) -> None:
    assert verify_batch(tmp_path, "nothing-here").errors == ["batch folder not found"]


@pytest.mark.parametrize(
    "name", ["departments.csv", "documents.parquet", "records.jsonl"]
)
def test_missing_data_file(full_batch: Path, copy_of, name: str) -> None:
    batch = copy_of(full_batch)
    (batch / name).unlink()
    assert any("missing or not a regular file" in e for e in errors_of(batch))


@pytest.mark.parametrize(
    "name",
    [
        "departments.csv",
        "employees.csv",
        "documents.parquet",
        "document_versions.parquet",
        "records.jsonl",
        "document_activities.jsonl",
    ],
)
def test_same_size_corruption_is_caught_by_sha256(
    full_batch: Path, copy_of, name: str
) -> None:
    batch = copy_of(full_batch)
    path = batch / name
    data = bytearray(path.read_bytes())
    data[len(data) // 2] ^= 0x01  # flip one bit, size unchanged
    path.write_bytes(bytes(data))
    dataset = name.rsplit(".", 1)[0]
    assert errors_of(batch) == [
        f"{dataset}: {name} SHA-256 does not match the manifest"
    ]


def test_size_change_is_caught_before_hashing(full_batch: Path, copy_of) -> None:
    batch = copy_of(full_batch)
    with (batch / "records.jsonl").open("ab") as file:
        file.write(b'{"record_id":"REC999999"}\n')
    (error,) = errors_of(batch)
    assert "records: records.jsonl has" in error and "manifest says" in error


@pytest.mark.parametrize(
    ("dataset", "delta"),
    [
        ("departments", 1),
        ("employees", -1),
        ("documents", 1),
        ("document_versions", -1),
        ("records", 1),
        ("document_activities", -1),
    ],
)
def test_wrong_row_counts_are_caught(
    full_batch: Path, copy_of, dataset: str, delta: int
) -> None:
    batch = copy_of(full_batch)
    manifest = read_manifest(batch)
    item = entry(manifest, dataset)
    item["row_count"] += delta
    write_manifest(batch, manifest)
    (error,) = errors_of(batch)
    assert error.startswith(f"{dataset}: counted ")


def test_rows_removed_and_manifest_rehashed_still_fail_on_count(
    full_batch: Path, copy_of
) -> None:
    batch = copy_of(full_batch)
    path = batch / "document_activities.jsonl"
    lines = path.read_bytes().splitlines(keepends=True)
    path.write_bytes(b"".join(lines[:-1]))
    rehash(batch, "document_activities")
    assert errors_of(batch) == [
        "document_activities: counted 5000 records, manifest says 5001"
    ]


def test_csv_records_are_counted_with_a_parser(demo_batch: Path, copy_of) -> None:
    # Replace employees.csv with quoted multiline fields: 3 records, 7 lines.
    batch = copy_of(demo_batch)
    path = batch / "employees.csv"
    header = path.read_text("utf-8").splitlines()[0]
    rows = [
        f'EMP00{n},"Name\nwith\nbreaks",DEP001,X,Y,2020-01-01,ACTIVE,,2026-01-01'
        for n in range(1, 4)
    ]
    path.write_text(header + "\n" + "\n".join(rows) + "\n", "utf-8")
    rehash(batch, "employees")
    assert errors_of(batch) == []


def test_unparseable_file_with_matching_hash_is_reported(
    demo_batch: Path, copy_of
) -> None:
    batch = copy_of(demo_batch)
    (batch / "documents.parquet").write_bytes(b"not a parquet file")
    rehash(batch, "documents")
    assert errors_of(batch) == ["documents: documents.parquet cannot be parsed"]


def test_parquet_with_a_different_schema_is_refused(demo_batch: Path, copy_of) -> None:
    batch = copy_of(demo_batch)
    path = batch / "documents.parquet"
    table = pq.read_table(path)
    # current_version rewritten as a string column.
    changed = table.set_column(
        table.schema.get_field_index("current_version"),
        "current_version",
        pa.array([str(v) for v in table.column("current_version").to_pylist()]),
    )
    path.unlink()
    pq.write_table(changed, path)
    rehash(batch, "documents")
    assert errors_of(batch) == ["documents: documents.parquet cannot be parsed"]


def test_unexpected_files_are_reported(demo_batch: Path, copy_of) -> None:
    batch = copy_of(demo_batch)
    (batch / "notes.txt").write_text("synthetic", "utf-8")
    (batch / "records.jsonl").write_text("", "utf-8")
    assert errors_of(batch) == [
        "unexpected file in batch: notes.txt",
        "unexpected file in batch: records.jsonl",
    ]


def test_symlinked_data_file_is_refused(demo_batch: Path, copy_of) -> None:
    batch = copy_of(demo_batch)
    path = batch / "departments.csv"
    real = batch.parent / "outside.csv"
    shutil.move(path, real)
    path.symlink_to(real)
    assert errors_of(batch) == [
        "departments: departments.csv is missing or not a regular file"
    ]


# --- Manifest entries ----------------------------------------------------------


def test_missing_required_dataset(full_batch: Path, copy_of) -> None:
    batch = copy_of(full_batch)
    manifest = read_manifest(batch)
    manifest["files"] = [e for e in manifest["files"] if e["dataset"] != "records"]
    write_manifest(batch, manifest)
    assert errors_of(batch) == [
        "records: required for full mode but not listed",
        "unexpected file in batch: records.jsonl",
    ]


def test_duplicate_dataset_entry(demo_batch: Path, copy_of) -> None:
    batch = copy_of(demo_batch)
    manifest = read_manifest(batch)
    manifest["files"].append(dict(entry(manifest, "employees")))
    write_manifest(batch, manifest)
    assert errors_of(batch) == ["employees: listed more than once"]


def test_demo_batch_with_full_datasets_is_refused(
    demo_batch: Path, full_batch: Path, copy_of
) -> None:
    # A demo manifest must never describe a six-input batch (section 8).
    batch = copy_of(demo_batch)
    manifest = read_manifest(batch)
    full_manifest = read_manifest(full_batch)
    shutil.copyfile(full_batch / "records.jsonl", batch / "records.jsonl")
    manifest["files"].append(entry(full_manifest, "records"))
    write_manifest(batch, manifest)
    assert errors_of(batch) == ["records: not expected in demo mode"]


@pytest.mark.parametrize(
    "name",
    [
        "../departments.csv",
        "/etc/passwd",
        "sub/departments.csv",
        "..",
        "departments.CSV",
        "employees.csv",
    ],
)
def test_file_names_other_than_the_contract_name_are_refused(
    demo_batch: Path, copy_of, name: str
) -> None:
    batch = copy_of(demo_batch)
    manifest = read_manifest(batch)
    entry(manifest, "departments")["file"] = name
    write_manifest(batch, manifest)
    errors = errors_of(batch)
    assert "departments: file must be departments.csv" in errors


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"bytes": -1}, "bytes and row_count must be integers >= 0"),
        ({"row_count": "4"}, "bytes and row_count must be integers >= 0"),
        ({"row_count": True}, "bytes and row_count must be integers >= 0"),
        ({"sha256": "ABC"}, "sha256 must be 64 lowercase hexadecimal characters"),
        ({"source_system": "RMS"}, "documents: source_system must be DMS"),
        ({"dataset": "unknown"}, "files[2] names an unknown dataset"),
    ],
)
def test_invalid_entry_fields(
    demo_batch: Path, copy_of, change: dict, message: str
) -> None:
    batch = copy_of(demo_batch)
    manifest = read_manifest(batch)
    entry(manifest, "documents").update(change)
    write_manifest(batch, manifest)
    assert any(message in error for error in errors_of(batch))


def test_entry_with_extra_or_missing_keys(demo_batch: Path, copy_of) -> None:
    batch = copy_of(demo_batch)
    manifest = read_manifest(batch)
    entry(manifest, "documents")["path"] = "/home/someone/documents.parquet"
    del entry(manifest, "employees")["sha256"]
    write_manifest(batch, manifest)
    errors = errors_of(batch)
    assert sum("must have exactly" in error for error in errors) == 2


# --- Manifest header -----------------------------------------------------------


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"schema_version": 2}, "schema_version must be 1"),
        ({"batch_id": "other"}, "batch_id does not match the batch folder"),
        ({"run_id": "not-a-run"}, "run_id must be 32 lowercase hexadecimal"),
        ({"profile": "huge"}, "profile is not a known extraction profile"),
        ({"mode": "full"}, "mode must be 'demo' for profile demo"),
        ({"variant": "faulty"}, "variant is not valid for this mode"),
        ({"as_of_utc": "2027-01-01 10:15"}, "as_of_utc must be a UTC timestamp"),
        ({"as_of_utc": "2027-01-01T10:15:00+05:30"}, "as_of_utc must be a UTC"),
        ({"password": "x"}, "manifest has unexpected keys: password"),
        ({"files": {}}, "files must be a list"),
    ],
)
def test_invalid_manifest_header(
    demo_batch: Path, copy_of, change: dict, message: str
) -> None:
    batch = copy_of(demo_batch)
    write_manifest(batch, read_manifest(batch) | change)
    assert any(message in error for error in errors_of(batch))


def test_missing_manifest_keys(demo_batch: Path, copy_of) -> None:
    batch = copy_of(demo_batch)
    manifest = read_manifest(batch)
    del manifest["as_of_utc"], manifest["profile"]
    write_manifest(batch, manifest)
    assert "manifest is missing keys: as_of_utc, profile" in errors_of(batch)


@pytest.mark.parametrize("content", [b"{not json", b"[]", b"\xff\xfe"])
def test_unreadable_manifest(demo_batch: Path, copy_of, content: bytes) -> None:
    batch = copy_of(demo_batch)
    (batch / MANIFEST_FILE).write_bytes(content)
    (error,) = errors_of(batch)
    assert "manifest.json" in error


@pytest.mark.parametrize("batch_id", ["../demo-batch", "a/b", ".staging", "", "."])
def test_unsafe_batch_ids_are_refused(demo_batch: Path, batch_id: str) -> None:
    with pytest.raises(ValueError, match="Invalid batch ID"):
        verify_batch(demo_batch.parent, batch_id)
