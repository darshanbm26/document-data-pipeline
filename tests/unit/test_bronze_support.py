"""Bronze preflight, raw readers, positions and replay decisions (T6, local only).

These tests exercise ``notebooks/bronze_support.py`` without Spark, Delta or
Databricks. Batches are produced by the real T5 extractor from generated
fixtures in temporary folders; storage is an in-memory fake with the same
interface as the Spark store. They prove the decision logic only: the actual
Delta writes are verified by running the notebooks in Databricks.
"""

from __future__ import annotations

import csv
import dataclasses
import json
import shutil
from collections import Counter
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from ingestion import batch as producer_batch
from ingestion import contracts as producer
from ingestion import verify as producer_verify
from ingestion.batch import file_sha256
from ingestion.pipeline import ExtractionRequest, extract_batch
from notebooks import bronze_support as bs
from tests.unit.ingestion_support import (
    SETTINGS,
    SMALL_SETTINGS,
    FakeConnector,
    api_client,
    tables_from_fixture,
)

AS_OF = datetime(2027, 1, 1, 10, 15, tzinfo=UTC)
LOADED_AT = datetime(2027, 1, 2, 9, 0, tzinfo=UTC)
FULL_COUNTS = {
    "departments": 10,
    "employees": 100,
    "documents": 1000,
    "document_versions": 2499,
    "records": 1000,
    "document_activities": 5001,
}
DEMO_COUNTS = {"departments": 2, "employees": 3, "documents": 4}


# --- Fixtures ----------------------------------------------------------------------


@pytest.fixture(scope="module")
def demo_source(demo_dir: Path, tmp_path_factory: pytest.TempPathFactory) -> Path:
    return extract_batch(
        ExtractionRequest(
            profile="demo",
            output_dir=tmp_path_factory.mktemp("bronze-demo"),
            source_dir=demo_dir.parent,
            batch_id="demo-batch",
        ),
        mysql_settings=SETTINGS,
        mysql_connect=FakeConnector(tables_from_fixture(demo_dir / "clean")),
        clock=lambda: AS_OF,
    ).batch_dir


@pytest.fixture(scope="module")
def full_source(small_dir: Path, tmp_path_factory: pytest.TempPathFactory) -> Path:
    records = small_dir / "faulty" / "rms" / "records.jsonl"
    with api_client(records, "small", "faulty") as client:
        return extract_batch(
            ExtractionRequest(
                profile="small",
                variant="faulty",
                output_dir=tmp_path_factory.mktemp("bronze-full"),
                source_dir=small_dir.parent,
                batch_id="full-batch",
            ),
            mysql_settings=SMALL_SETTINGS,
            mysql_connect=FakeConnector(tables_from_fixture(small_dir / "faulty")),
            records_client=client,
            clock=lambda: AS_OF,
        ).batch_dir


def raw_parameters(volume: Path | str, profile: str, batch_id: str) -> dict:
    return {
        "catalog": "workspace",
        "schema_mapping": '{"bronze": "bronze", "audit": "audit"}',
        "volume_root": str(volume),
        "profile": profile,
        "batch_id": batch_id,
        "reporting_date": "2026-12-30",
        "table_prefix": "",
        "chunk_size": "",
    }


def upload(batch: Path, volume: Path, batch_id: str | None = None) -> Path:
    """Copy a batch the way the operator uploads it: <volume>/batches/<id>/."""
    target = volume / bs.BATCHES_FOLDER / (batch_id or batch.name)
    shutil.copytree(batch, target)
    return target


def params_for(volume: Path, profile: str, batch_id: str, **changes: Any):
    # Temporary folders are not /Volumes paths, so the validated parameters
    # are built with a real-looking root and then pointed at the temp folder.
    params, errors = bs.parse_parameters(
        raw_parameters("/Volumes/workspace/landing/files", profile, batch_id)
    )
    assert not errors, errors
    assert params is not None
    return dataclasses.replace(params, volume_root=str(volume), **changes)


@pytest.fixture
def volume(tmp_path: Path) -> Path:
    root = tmp_path / "volume"
    (root / bs.BATCHES_FOLDER).mkdir(parents=True)
    return root


@pytest.fixture
def demo(volume: Path, demo_source: Path) -> tuple[Path, bs.BronzeParameters]:
    return upload(demo_source, volume), params_for(volume, "demo", "demo-batch")


@pytest.fixture
def full(volume: Path, full_source: Path) -> tuple[Path, bs.BronzeParameters]:
    return upload(full_source, volume), params_for(volume, "small", "full-batch")


def read_manifest(batch: Path) -> dict:
    return json.loads((batch / bs.MANIFEST_FILE).read_text("utf-8"))


def write_manifest(batch: Path, manifest: dict) -> None:
    (batch / bs.MANIFEST_FILE).write_text(json.dumps(manifest, indent=2), "utf-8")


def entry(manifest: dict, dataset: str) -> dict:
    return next(e for e in manifest["files"] if e["dataset"] == dataset)


def rehash(batch: Path, dataset: str, row_count: int | None = None) -> None:
    """Make the manifest agree with a changed file's bytes (and optionally count)."""
    manifest = read_manifest(batch)
    item = entry(manifest, dataset)
    path = batch / item["file"]
    item["bytes"] = path.stat().st_size
    item["sha256"] = file_sha256(path)
    if row_count is not None:
        item["row_count"] = row_count
    write_manifest(batch, manifest)


def failures(report: bs.PreflightReport) -> list[tuple[str, str, str]]:
    return [(c.dataset, c.name, c.detail) for c in report.failures()]


def failed_names(report: bs.PreflightReport) -> set[tuple[str, str]]:
    return {(c.dataset, c.name) for c in report.failures()}


class FakeStore:
    """In-memory stand-in for the Delta store, with optional interruption."""

    def __init__(self, fail_after_inserts: int | None = None) -> None:
        self.tables: dict[str, list[tuple]] = {}
        self.deliveries: list[dict[str, Any]] = []
        self.fail_after_inserts = fail_after_inserts
        self.inserts = 0
        self.incompatible: dict[str | None, list[str]] = {}

    def table_problems(self, dataset: str | None) -> list[str]:
        return self.incompatible.get(dataset, [])

    def saved_deliveries(self, batch_id: str) -> list[dict[str, Any]]:
        return [dict(e) for e in self.deliveries if e["batch_id"] == batch_id]

    @staticmethod
    def _index(dataset: str, column: str) -> int:
        return [name for name, _ in bs.bronze_columns(dataset)].index(column)

    def batch_rows(self, dataset: str, batch_id: str, source_file: str) -> list:
        b = self._index(dataset, bs.BATCH_ID_COLUMN)
        f = self._index(dataset, bs.SOURCE_FILE_COLUMN)
        return [
            r
            for r in self.tables.get(dataset, [])
            if r[b] == batch_id and r[f] == source_file
        ]

    def row_stats(self, dataset: str, batch_id: str, source_file: str) -> bs.RowStats:
        p = self._index(dataset, bs.POSITION_COLUMN)
        positions = [r[p] for r in self.batch_rows(dataset, batch_id, source_file)]
        if not positions:
            return bs.RowStats()
        return bs.RowStats(
            len(positions), len(set(positions)), min(positions), max(positions)
        )

    def ensure_tables(self, datasets) -> None:
        for dataset in datasets:
            self.tables.setdefault(dataset, [])

    def insert_rows(self, dataset: str, rows: list[tuple], skip_existing: bool):
        if self.fail_after_inserts is not None and (
            self.inserts >= self.fail_after_inserts
        ):
            raise RuntimeError("simulated interruption")
        self.inserts += 1
        if skip_existing:
            key = [self._index(dataset, c) for c in bs.WRITE_KEY]
            existing = {tuple(r[i] for i in key) for r in self.tables[dataset]}
            rows = [r for r in rows if tuple(r[i] for i in key) not in existing]
        self.tables[dataset].extend(rows)

    def record_delivery(self, event: dict[str, Any]) -> None:
        self.deliveries.append(dict(event))


def load(store: FakeStore, params: bs.BronzeParameters, attempt: str = "a1"):
    report = bs.preflight_batch(params)
    assert report.ok, failures(report)
    return bs.load_batch(
        store, report, params, LOADED_AT, attempt, clock=lambda: LOADED_AT
    )


def by_dataset(summary: list[dict]) -> dict[str, dict]:
    return {row["dataset"]: row for row in summary}


# --- Contract parity with the producer side -----------------------------------------


def test_consumer_contract_matches_the_extraction_contract() -> None:
    assert set(bs.DATASETS) == set(producer.DATASETS)
    for name, spec in producer.DATASETS.items():
        mine = bs.DATASETS[name]
        assert (
            mine.source_system,
            mine.file_name,
            mine.file_format,
            mine.fields,
        ) == (spec.source_system, spec.file_name, spec.file_format, spec.fields)
        if spec.arrow_schema is None:
            assert mine.arrow_schema is None
        else:
            assert mine.arrow_schema.equals(spec.arrow_schema, check_metadata=True)
    assert bs.MODE_DATASETS == producer.MODE_DATASETS
    assert bs.PROFILE_MODES == producer.PROFILE_MODES
    assert (bs.VARIANTS, bs.DEMO_VARIANTS) == (
        producer.VARIANTS,
        producer.DEMO_VARIANTS,
    )
    assert bs.SCHEMA_VERSION == producer.SCHEMA_VERSION
    assert bs.MANIFEST_FILE == producer.MANIFEST_FILE
    assert bs.MANIFEST_KEYS == producer_verify.MANIFEST_KEYS
    assert bs.FILE_KEYS == producer_verify.FILE_KEYS
    assert bs.TIMESTAMP_FORMAT == producer_batch.TIMESTAMP_FORMAT
    for pattern in ("BATCH_ID_PATTERN", "RUN_ID_PATTERN", "SHA256_PATTERN"):
        assert getattr(bs, pattern).pattern == getattr(producer_batch, pattern).pattern


def test_bronze_columns_keep_source_fields_and_add_metadata() -> None:
    metadata = [
        ("_batch_id", "string"),
        ("_source_system", "string"),
        ("_source_file", "string"),
        ("_source_row_position", "bigint"),
        ("_ingestion_timestamp", "timestamp"),
    ]
    employees = bs.bronze_columns("employees")
    assert employees[-5:] == metadata
    assert all(kind == "string" for _, kind in employees[:-5])
    documents = dict(bs.bronze_columns("documents"))
    assert documents["created_date"] == "timestamp"
    assert documents["expiry_date"] == "date"
    assert documents["current_version"] == "int"
    assert documents["file_size_kb"] == "bigint"
    activities = bs.bronze_columns("document_activities")
    assert activities[-6] == ("_raw_payload", "string")
    assert ("details", "string") in activities


# --- Parameters ----------------------------------------------------------------------


def test_valid_parameters_are_parsed() -> None:
    raw = raw_parameters("/Volumes/workspace/landing/files/", "small", "b-1")
    raw["table_prefix"] = "ddp_"
    raw["chunk_size"] = "250"
    params, errors = bs.parse_parameters(raw)
    assert errors == []
    assert params is not None
    assert params.mode == "full" and params.datasets == tuple(bs.DATASETS)
    assert params.volume_root == "/Volumes/workspace/landing/files"
    assert params.batch_dir == Path("/Volumes/workspace/landing/files/batches/b-1")
    assert params.reporting_date == date(2026, 12, 30)
    assert params.chunk_size == 250
    assert params.table_name("records") == "`workspace`.`bronze`.`ddp_records`"
    assert params.delivery_table == "`workspace`.`audit`.`ddp_bronze_deliveries`"


def test_missing_parameters_are_all_reported() -> None:
    params, errors = bs.parse_parameters({})
    assert params is None
    text = " | ".join(errors)
    for name in ("catalog", "schema_mapping", "volume_root", "profile", "batch_id"):
        assert name in text
    assert "reporting_date" in text


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("catalog", "work space"),
        ("catalog", "a`; DROP TABLE x; --"),
        ("schema_mapping", "bronze"),
        ("schema_mapping", '{"bronze": "bronze"}'),
        ("schema_mapping", '{"bronze": "bronze", "audit": "a.b"}'),
        ("volume_root", "dbfs:/mnt/landing"),
        ("volume_root", "Volumes/workspace/landing/files"),
        ("volume_root", "/Volumes/workspace/landing"),
        ("volume_root", "/Volumes/workspace/../landing/files"),
        ("volume_root", "/mnt/workspace/landing/files"),
        ("volume_root", "/Volumes/workspace//files/x"),
        ("profile", "scale-ish"),
        ("batch_id", "../demo"),
        ("batch_id", ".staging"),
        ("reporting_date", "30-12-2026"),
        ("reporting_date", "2026-02-30"),
        ("table_prefix", "ddp-"),
        ("chunk_size", "0"),
        ("chunk_size", "many"),
    ],
)
def test_invalid_parameters_are_refused(name: str, value: str) -> None:
    raw = raw_parameters("/Volumes/workspace/landing/files", "demo", "demo-live-001")
    raw[name] = value
    params, errors = bs.parse_parameters(raw)
    assert params is None
    assert errors


def test_identifiers_are_validated_before_quoting() -> None:
    assert bs.quote_name("workspace", "bronze", "documents") == (
        "`workspace`.`bronze`.`documents`"
    )
    with pytest.raises(ValueError):
        bs.quote_name("workspace", "bronze`.`x")


# --- Preflight: valid batches -----------------------------------------------------


def test_demo_batch_passes_and_skips_full_only_datasets(demo) -> None:
    _, params = demo
    report = bs.preflight_batch(params)
    assert report.ok, failures(report)
    assert {d: f.counted for d, f in report.files.items()} == DEMO_COUNTS
    skipped = {c.dataset for c in report.checks if c.status == bs.SKIPPED}
    assert skipped == {"document_versions", "records", "document_activities"}


def test_full_batch_passes_with_all_six_counts(full) -> None:
    _, params = full
    report = bs.preflight_batch(params)
    assert report.ok, failures(report)
    assert {d: f.counted for d, f in report.files.items()} == FULL_COUNTS
    assert not [c for c in report.checks if c.status == bs.SKIPPED]


# --- Preflight: broken batches ----------------------------------------------------


def test_missing_batch_folder_fails(volume: Path) -> None:
    report = bs.preflight_batch(params_for(volume, "demo", "absent"))
    assert ("-", "batch.directory") in failed_names(report)
    assert not report.ok


def test_missing_manifest_fails_and_skips_files(demo) -> None:
    batch, params = demo
    (batch / bs.MANIFEST_FILE).unlink()
    report = bs.preflight_batch(params)
    assert ("-", "manifest.present") in failed_names(report)
    assert all(c.status == bs.SKIPPED for c in report.checks if c.dataset != "-"), (
        report.rows()
    )


def test_invalid_json_manifest_fails(demo) -> None:
    batch, params = demo
    (batch / bs.MANIFEST_FILE).write_text("{not json", "utf-8")
    assert ("-", "manifest.json") in failed_names(bs.preflight_batch(params))


@pytest.mark.parametrize(
    ("change", "check"),
    [
        ({"schema_version": 2}, "manifest.schema_version"),
        ({"batch_id": "other-batch"}, "manifest.identity"),
        ({"profile": "small", "mode": "full"}, "manifest.identity"),
        ({"mode": "full"}, "manifest.identity"),
        ({"run_id": "XYZ"}, "manifest.identity"),
        ({"variant": "faulty"}, "manifest.identity"),
        ({"as_of_utc": "2027-01-01 10:15"}, "manifest.identity"),
        ({"extra": 1}, "manifest.keys"),
    ],
)
def test_manifest_header_problems_fail(demo, change: dict, check: str) -> None:
    batch, params = demo
    manifest = read_manifest(batch)
    manifest.update(change)
    write_manifest(batch, manifest)
    assert ("-", check) in failed_names(bs.preflight_batch(params))


def test_missing_required_dataset_fails(demo) -> None:
    batch, params = demo
    manifest = read_manifest(batch)
    manifest["files"] = [e for e in manifest["files"] if e["dataset"] != "employees"]
    write_manifest(batch, manifest)
    report = bs.preflight_batch(params)
    assert ("-", "manifest.datasets") in failed_names(report)
    assert "employees is required" in report.failures()[0].detail


def test_dataset_outside_demo_mode_fails(demo, full_source: Path) -> None:
    batch, params = demo
    shutil.copy(full_source / "records.jsonl", batch / "records.jsonl")
    manifest = read_manifest(batch)
    manifest["files"].append(entry(read_manifest(full_source), "records"))
    write_manifest(batch, manifest)
    report = bs.preflight_batch(params)
    details = " ".join(c.detail for c in report.failures())
    assert "records is not expected in demo mode" in details


def test_duplicate_dataset_entry_fails(demo) -> None:
    batch, params = demo
    manifest = read_manifest(batch)
    manifest["files"].append(dict(entry(manifest, "documents")))
    write_manifest(batch, manifest)
    report = bs.preflight_batch(params)
    assert "documents listed more than once" in " ".join(
        c.detail for c in report.failures()
    )


@pytest.mark.parametrize(
    "name", ["../employees.csv", "/etc/passwd", "sub/employees.csv", "..", "a\\b"]
)
def test_unsafe_relative_paths_fail_before_any_file_access(demo, name: str) -> None:
    batch, params = demo
    manifest = read_manifest(batch)
    entry(manifest, "employees")["file"] = name
    write_manifest(batch, manifest)
    report = bs.preflight_batch(params)
    check = next(c for c in report.failures() if c.dataset == "employees")
    assert check.name == "file.path"
    assert "unsafe relative file name" in check.detail


def test_wrong_fixed_file_name_fails(demo) -> None:
    batch, params = demo
    manifest = read_manifest(batch)
    entry(manifest, "employees")["file"] = "staff.csv"
    write_manifest(batch, manifest)
    assert ("employees", "file.path") in failed_names(bs.preflight_batch(params))


def test_missing_file_fails(demo) -> None:
    batch, params = demo
    (batch / "documents.parquet").unlink()
    assert ("documents", "file.exists") in failed_names(bs.preflight_batch(params))


def test_size_mismatch_fails_before_hashing(demo) -> None:
    batch, params = demo
    with (batch / "departments.csv").open("ab") as file:
        file.write(b"\n")
    report = bs.preflight_batch(params)
    assert ("departments", "file.bytes") in failed_names(report)
    assert not any(
        c.dataset == "departments" and c.name == "file.sha256" for c in report.checks
    )


def test_checksum_mismatch_fails_before_parsing(demo) -> None:
    batch, params = demo
    path = batch / "employees.csv"
    data = bytearray(path.read_bytes())
    data[-3] = ord("X") if data[-3] != ord("X") else ord("Y")
    path.write_bytes(bytes(data))
    report = bs.preflight_batch(params)
    assert ("employees", "file.sha256") in failed_names(report)
    assert not any(
        c.dataset == "employees" and c.name == "file.parse" for c in report.checks
    )


def test_count_mismatch_fails(demo) -> None:
    batch, params = demo
    rehash(batch, "employees", row_count=4)
    check = next(c for c in bs.preflight_batch(params).failures())
    assert (check.dataset, check.name) == ("employees", "file.count")
    assert "counted 3 records, manifest says 4" in check.detail


def test_unexpected_file_in_batch_fails(demo) -> None:
    batch, params = demo
    (batch / "notes.txt").write_text("hello", "utf-8")
    report = bs.preflight_batch(params)
    assert ("-", "batch.unexpected_entries") in failed_names(report)


def test_ragged_csv_row_fails_instead_of_being_dropped(demo) -> None:
    batch, params = demo
    with (batch / "employees.csv").open("a", encoding="utf-8", newline="") as file:
        file.write("EMP999,Only,Three\n")
    rehash(batch, "employees", row_count=4)
    check = next(c for c in bs.preflight_batch(params).failures())
    assert (check.dataset, check.name) == ("employees", "file.parse")
    assert "record 4 has 3 fields" in check.detail


def test_csv_header_drift_fails(demo) -> None:
    batch, params = demo
    path = batch / "departments.csv"
    text = path.read_text("utf-8").replace("department_name", "dept_name", 1)
    path.write_text(text, "utf-8")
    rehash(batch, "departments")
    assert ("departments", "file.parse") in failed_names(bs.preflight_batch(params))


def test_jsonl_line_that_is_not_an_object_fails(full) -> None:
    batch, params = full
    with (batch / "records.jsonl").open("ab") as file:
        file.write(b"[1, 2]\n")
    rehash(batch, "records", row_count=1001)
    check = next(c for c in bs.preflight_batch(params).failures())
    assert (check.dataset, check.name) == ("records", "file.parse")
    assert "line 1001 is not a JSON object" in check.detail


# --- Readers, positions and raw preservation ----------------------------------------


def test_quoted_multiline_csv_field_is_one_record(demo) -> None:
    batch, params = demo
    path = batch / "departments.csv"
    with path.open(encoding="utf-8", newline="") as file:
        rows = list(csv.reader(file))
    rows[1][1] = "Under\nwriting, with a comma"
    with path.open("w", encoding="utf-8", newline="") as file:
        csv.writer(file, lineterminator="\n").writerows(rows)
    rehash(batch, "departments")
    report = bs.preflight_batch(params)
    assert report.ok, failures(report)
    assert report.files["departments"].counted == 2
    positions = list(bs.iter_source_rows(path, "departments"))
    assert [p for p, _ in positions] == [1, 2]
    assert positions[0][1][1] == "Under\nwriting, with a comma"


def test_csv_values_stay_raw_text(tmp_path: Path) -> None:
    path = tmp_path / "employees.csv"
    fields = bs.DATASETS["employees"].fields
    path.write_text(
        ",".join(fields)
        + "\n007,Asha Rao,DEP001,Clerk,Pune,2026-02-30,on-leave?,,not a time\n",
        "utf-8",
    )
    [(position, values)] = list(bs.iter_source_rows(path, "employees"))
    assert position == 1
    assert values[0] == "007"  # leading zeroes kept
    assert values[5] == "2026-02-30"  # invalid date kept
    assert values[6] == "on-leave?"  # unknown category kept
    assert values[7] == ""  # empty field kept as written
    assert values[8] == "not a time"


def test_jsonl_fields_and_raw_payload_are_preserved(tmp_path: Path) -> None:
    path = tmp_path / "document_activities.jsonl"
    line = (
        '{"activity_id":"ACT0001","document_id":"DOC001","workflow_id":null,'
        '"version_number":1,"activity_type":"MYSTERY","performed_by":"EMP001",'
        '"activity_timestamp":"2026-13-01T00:00:00Z",'
        '"details":{"previous_status":null,"new_status":"DRAFT","comments":"ok"},'
        '"extra":true}'
    )
    path.write_text(line + "\n" + line + "\n", "utf-8")
    rows = list(bs.iter_source_rows(path, "document_activities"))
    assert [p for p, _ in rows] == [1, 2]  # identical events, distinct positions
    values = rows[0][1]
    assert values[2] is None  # null stays null
    assert values[3] == "1"
    assert values[4] == "MYSTERY"
    assert values[6] == "2026-13-01T00:00:00Z"
    assert json.loads(values[7]) == {
        "previous_status": None,
        "new_status": "DRAFT",
        "comments": "ok",
    }
    assert values[8] == line  # original line, including the unexpected key


@pytest.mark.parametrize("batch_size", [1, 7, 5000])
def test_parquet_positions_are_deterministic_across_chunking(
    full, batch_size: int
) -> None:
    batch, _ = full
    path = batch / "document_versions.parquet"
    rows = list(bs.iter_source_rows(path, "document_versions", batch_size))
    assert [p for p, _ in rows] == list(range(1, 2500))
    table = pq.read_table(path)
    assert [v for _, v in rows] == [tuple(r.values()) for r in table.to_pylist()]


def test_parquet_types_and_nulls_are_kept(demo) -> None:
    batch, _ = demo
    rows = [v for _, v in bs.iter_source_rows(batch / "documents.parquet", "documents")]
    fields = bs.DATASETS["documents"].fields
    by_id = {r[0]: dict(zip(fields, r, strict=True)) for r in rows}
    assert by_id["DOC003"]["owner_id"] is None
    created = by_id["DOC001"]["created_date"]
    assert isinstance(created, datetime) and created.utcoffset().total_seconds() == 0
    assert isinstance(by_id["DOC001"]["current_version"], int)


def test_bronze_rows_append_metadata_in_column_order(demo) -> None:
    batch, _ = demo
    rows = list(
        bs.bronze_rows(batch / "employees.csv", "employees", "demo-batch", LOADED_AT)
    )
    names = [n for n, _ in bs.bronze_columns("employees")]
    first = dict(zip(names, rows[0], strict=True))
    assert first["_batch_id"] == "demo-batch"
    assert first["_source_system"] == "EMS"
    assert first["_source_file"] == "employees.csv"
    assert first["_source_row_position"] == 1
    assert first["_ingestion_timestamp"] == LOADED_AT
    assert [list(c) for c in bs.chunked(range(5), 2)] == [[0, 1], [2, 3], [4]]


# --- Replay decisions ----------------------------------------------------------------


def test_decide_replay_covers_every_case() -> None:
    done = bs.RowStats(3, 3, 1, 3)
    empty = bs.RowStats()

    def action(saved, changes=(), before=empty):
        return bs.decide_replay("employees", 3, saved, list(changes), before).action

    assert action([]) == bs.LOAD
    assert action([{"status": bs.STARTED}]) == bs.RECOVER
    assert action([], before=bs.RowStats(2, 2, 1, 2)) == bs.RECOVER
    assert action([{"status": bs.COMPLETED}], before=done) == bs.SKIP
    assert action([{"status": bs.COMPLETED}], before=bs.RowStats(2, 2, 1, 2)) == (
        bs.INCONSISTENT
    )
    assert action([{"status": bs.COMPLETED}], ["file_sha256"], done) == bs.REJECT


def test_batch_row_problems() -> None:
    assert bs.batch_row_problems(bs.RowStats(3, 3, 1, 3), 3) == []
    assert bs.batch_row_problems(bs.RowStats(), 0) == []
    assert bs.batch_row_problems(bs.RowStats(4, 3, 1, 3), 4)
    assert bs.batch_row_problems(bs.RowStats(3, 3, 2, 4), 3)


def test_column_problems_detect_drift() -> None:
    expected = [("a", "string"), ("b", "bigint")]
    assert bs.column_problems(expected, expected) == []
    assert bs.column_problems([("a", "string")], expected) == ["missing columns: b"]
    assert "b is int, expected bigint" in bs.column_problems(
        [("a", "string"), ("b", "int")], expected
    )
    assert bs.column_problems(list(reversed(expected)), expected) == [
        "columns are in a different order"
    ]


# --- Load, replay and recovery (in-memory store) -----------------------------------


def test_demo_first_run_then_identical_replay(demo) -> None:
    _, params = demo
    store = FakeStore()
    first = by_dataset(load(store, params))
    for dataset, count in DEMO_COUNTS.items():
        row = first[dataset]
        assert (row["expected_manifest_count"], row["actual_source_count"]) == (
            count,
            count,
        )
        assert (row["existing_batch_rows"], row["newly_inserted_rows"]) == (0, count)
        assert row["final_batch_row_count"] == count
        assert (row["validation_status"], row["replay_status"]) == (
            "PASS",
            "FIRST_LOAD",
        )
    for dataset in ("document_versions", "records", "document_activities"):
        assert (
            first[dataset]["validation_status"],
            first[dataset]["replay_status"],
        ) == (
            "SKIPPED",
            "NOT_IN_MODE",
        )
    assert [e["status"] for e in store.deliveries] == ["STARTED", "COMPLETED"] * 3

    second = by_dataset(load(store, params, attempt="a2"))
    for dataset, count in DEMO_COUNTS.items():
        row = second[dataset]
        assert row["existing_batch_rows"] == count
        assert row["newly_inserted_rows"] == 0
        assert row["final_batch_row_count"] == count
        assert row["replay_status"] == "REPLAY_SKIPPED"
    assert len(store.deliveries) == 6  # a skipped replay writes nothing
    assert {d: len(rows) for d, rows in store.tables.items()} == DEMO_COUNTS


def test_full_batch_preserves_identical_repeated_events(full) -> None:
    batch, params = full
    store = FakeStore()
    summary = by_dataset(load(store, dataclasses.replace(params, chunk_size=700)))
    assert {d: summary[d]["final_batch_row_count"] for d in FULL_COUNTS} == FULL_COUNTS
    payload = [n for n, _ in bs.bronze_columns("document_activities")].index(
        "_raw_payload"
    )
    lines = Counter(r[payload] for r in store.tables["document_activities"])
    duplicated = [line for line, n in lines.items() if n > 1]
    assert duplicated, "the faulty fixture contains a duplicated activity event"
    raw_lines = (batch / "document_activities.jsonl").read_text("utf-8").splitlines()
    assert Counter(raw_lines) == lines  # nothing collapsed, nothing added


def test_changed_content_under_the_same_batch_id_is_rejected(demo) -> None:
    batch, params = demo
    store = FakeStore()
    load(store, params)
    before = {d: list(rows) for d, rows in store.tables.items()}
    path = batch / "departments.csv"
    path.write_text(path.read_text("utf-8").replace("Underwriting", "Under-writing"))
    rehash(batch, "departments")
    report = bs.preflight_batch(params)
    assert report.ok  # the batch itself is consistent...
    with pytest.raises(bs.BronzeLoadError, match="departments") as caught:
        bs.load_batch(store, report, params, LOADED_AT, "a2", lambda: LOADED_AT)
    rows = by_dataset(caught.value.summary)
    assert rows["departments"]["replay_status"] == "REJECTED_CHANGED"
    assert "file_sha256" in str(caught.value)
    assert store.tables == before  # ...but nothing was written
    assert len(store.deliveries) == 6


def test_new_run_id_under_the_same_batch_id_is_rejected(demo) -> None:
    batch, params = demo
    store = FakeStore()
    load(store, params)
    manifest = read_manifest(batch)
    manifest["run_id"] = "f" * 32
    write_manifest(batch, manifest)
    with pytest.raises(bs.BronzeLoadError, match="extraction_run_id"):
        load(store, params)


def test_interrupted_load_recovers_without_duplicates(full) -> None:
    _, params = full
    params = dataclasses.replace(params, chunk_size=400)
    store = FakeStore(fail_after_inserts=6)
    with pytest.raises(RuntimeError, match="simulated interruption"):
        load(store, params, attempt="a1")
    partial = {d: len(r) for d, r in store.tables.items()}
    assert 0 < sum(partial.values()) < sum(FULL_COUNTS.values())

    store.fail_after_inserts = None
    summary = by_dataset(load(store, params, attempt="a2"))
    for dataset, count in FULL_COUNTS.items():
        row = summary[dataset]
        assert row["final_batch_row_count"] == count
        assert row["existing_batch_rows"] + row["newly_inserted_rows"] == count
        assert row["validation_status"] == "PASS"
    assert summary["departments"]["replay_status"] == "REPLAY_SKIPPED"
    interrupted = "document_versions"  # 400 of 2,499 rows landed before the stop
    assert 0 < partial[interrupted] < FULL_COUNTS[interrupted]
    assert summary[interrupted]["replay_status"] == "RECOVERED"
    for dataset, rows in store.tables.items():
        key = [FakeStore._index(dataset, c) for c in bs.WRITE_KEY]
        assert len({tuple(r[i] for i in key) for r in rows}) == len(rows)

    third = by_dataset(load(store, params, attempt="a3"))
    assert {third[d]["newly_inserted_rows"] for d in FULL_COUNTS} == {0}


def test_crash_after_rows_before_completion_is_recovered(demo) -> None:
    _, params = demo
    store = FakeStore()
    load(store, params)
    # Simulate losing the COMPLETED event of employees after its rows landed.
    store.deliveries = [
        e
        for e in store.deliveries
        if not (e["dataset"] == "employees" and e["status"] == bs.COMPLETED)
    ]
    row = by_dataset(load(store, params, attempt="a2"))["employees"]
    assert (row["replay_status"], row["newly_inserted_rows"]) == ("RECOVERED", 0)
    assert row["final_batch_row_count"] == 3


def test_missing_persisted_rows_block_a_completed_replay(demo) -> None:
    _, params = demo
    store = FakeStore()
    load(store, params)
    store.tables["employees"].pop()
    with pytest.raises(bs.BronzeLoadError, match="employees") as caught:
        load(store, params, attempt="a2")
    assert by_dataset(caught.value.summary)["employees"]["replay_status"] == (
        "INCONSISTENT"
    )


def test_earlier_batches_are_preserved(volume: Path, demo_source: Path) -> None:
    upload(demo_source, volume, "demo-batch")
    upload(demo_source, volume, "demo-batch-2")
    manifest = read_manifest(volume / "batches" / "demo-batch-2")
    manifest["batch_id"] = "demo-batch-2"
    write_manifest(volume / "batches" / "demo-batch-2", manifest)
    store = FakeStore()
    load(store, params_for(volume, "demo", "demo-batch"))
    second = by_dataset(load(store, params_for(volume, "demo", "demo-batch-2")))
    # Counts are per batch: the second batch is a first load, not a replay.
    assert second["documents"]["replay_status"] == "FIRST_LOAD"
    assert second["documents"]["final_batch_row_count"] == 4
    assert len(store.tables["documents"]) == 8  # no cross-delivery deduplication


def test_mode_change_under_the_same_batch_id_is_rejected(
    volume: Path, demo_source: Path, full_source: Path
) -> None:
    upload(full_source, volume, "shared-id")
    full_batch = volume / "batches" / "shared-id"
    manifest = read_manifest(full_batch)
    manifest["batch_id"] = "shared-id"
    write_manifest(full_batch, manifest)
    store = FakeStore()
    load(store, params_for(volume, "small", "shared-id"))

    shutil.rmtree(full_batch)
    upload(demo_source, volume, "shared-id")
    manifest = read_manifest(full_batch)
    manifest["batch_id"] = "shared-id"
    write_manifest(full_batch, manifest)
    with pytest.raises(bs.BronzeLoadError) as caught:
        load(store, params_for(volume, "demo", "shared-id"))
    assert "missing from the incoming manifest" in str(caught.value)


def test_incompatible_existing_table_blocks_all_writes(demo) -> None:
    _, params = demo
    store = FakeStore()
    store.incompatible["employees"] = ["missing columns: _source_row_position"]
    with pytest.raises(bs.BronzeLoadError, match="incompatible tables"):
        load(store, params)
    assert store.tables == {} and store.deliveries == []


def test_failed_preflight_refuses_the_load(demo) -> None:
    batch, params = demo
    (batch / "documents.parquet").unlink()
    report = bs.preflight_batch(params)
    store = FakeStore()
    with pytest.raises(bs.BronzeLoadError, match="preflight failed"):
        bs.load_batch(store, report, params, LOADED_AT, "a1", lambda: LOADED_AT)
    assert store.tables == {} and store.deliveries == []


# --- run_preflight: full check sequence ---------------------------------------------


@pytest.fixture
def local_volumes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Accept temporary folders as volume roots for run_preflight tests."""
    monkeypatch.setattr(bs, "validate_volume_root", lambda value: [])


def passing_namespace(params: bs.BronzeParameters) -> list[bs.Check]:
    return [bs.Check("catalog.access", bs.PASS), bs.Check("volume.access", bs.PASS)]


def test_run_preflight_without_spark_stops(volume: Path) -> None:
    params, report = bs.run_preflight(
        raw_parameters(volume, "demo", "demo-batch"),
        spark_available=False,
        namespace_checks=passing_namespace,
        store_factory=lambda p: FakeStore(),
    )
    assert params is None and not report.ok
    assert [c.status for c in report.checks] == ["FAIL", "SKIPPED"]


def test_run_preflight_reports_parameter_errors(volume: Path) -> None:
    raw = raw_parameters(volume, "demo", "demo-batch")
    raw["catalog"] = ""
    params, report = bs.run_preflight(raw, True, passing_namespace, lambda p: None)
    assert params is None
    assert ("-", "parameters") in failed_names(report)


def test_run_preflight_skips_files_when_the_volume_fails(
    local_volumes: None, demo
) -> None:
    _, params = demo

    def no_volume(p: bs.BronzeParameters) -> list[bs.Check]:
        return [bs.Check("volume.access", bs.FAIL, "PermissionError")]

    _, report = bs.run_preflight(
        raw_parameters(params.volume_root, "demo", "demo-batch"),
        True,
        no_volume,
        lambda p: FakeStore(),
    )
    assert report.checks[-1].name == "batch.checks"
    assert report.checks[-1].status == bs.SKIPPED


def test_run_preflight_passes_and_previews_replay(local_volumes: None, demo) -> None:
    _, params = demo
    store = FakeStore()
    raw = raw_parameters(params.volume_root, "demo", "demo-batch")
    checked, report = bs.run_preflight(raw, True, passing_namespace, lambda p: store)
    assert report.ok, failures(report)
    decisions = [c for c in report.checks if c.name == "replay.decision"]
    assert [c.detail.split(":")[0] for c in decisions] == ["LOAD"] * 3

    assert checked is not None
    load(store, checked)
    _, report = bs.run_preflight(raw, True, passing_namespace, lambda p: store)
    decisions = [c for c in report.checks if c.name == "replay.decision"]
    assert [c.detail.split(":")[0] for c in decisions] == ["SKIP"] * 3


def test_run_preflight_fails_on_incompatible_tables(local_volumes: None, demo) -> None:
    _, params = demo
    store = FakeStore()
    store.incompatible[None] = ["exists as parquet, not a Delta table"]
    raw = raw_parameters(params.volume_root, "demo", "demo-batch")
    _, report = bs.run_preflight(raw, True, passing_namespace, lambda p: store)
    assert ("bronze_deliveries", "table.compatible") in failed_names(report)
    assert report.checks[-1].status == bs.SKIPPED


def test_summary_text_table() -> None:
    text = bs.format_rows([{"a": 1, "b": None}, {"a": 22, "b": "x"}])
    assert text.splitlines()[0].split() == ["a", "b"]
    assert bs.format_rows([]) == "(no rows)"
