"""Demo and full batch extraction end to end, with simulated sources.

EMS and WMS drops are generated fixtures in pytest temporary folders. MySQL
is a fake connection holding the fixture's DMS rows; the RMS API is the real
FastAPI app called in-process. No database, server or network is used.
"""

from __future__ import annotations

import json
import shutil
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion.batch import BatchExistsError, ExtractionError, file_sha256
from ingestion.contracts import DOCUMENTS_SCHEMA, MANIFEST_FILE
from ingestion.pipeline import ExtractionRequest, extract_batch
from ingestion.rms import RecordsClient
from ingestion.verify import verify_batch
from tests.unit.ingestion_support import (
    API_URL,
    SETTINGS,
    SMALL_SETTINGS,
    SYNTHETIC_PASSWORD,
    FakeConnector,
    ScriptedSession,
    api_client,
    healthy,
    never_connect,
    tables_from_fixture,
)

AS_OF = datetime(2027, 1, 1, 10, 15, tzinfo=UTC)
DEMO_FILES = {"departments.csv", "employees.csv", "documents.parquet", MANIFEST_FILE}
FULL_FILES = DEMO_FILES | {
    "document_versions.parquet",
    "records.jsonl",
    "document_activities.jsonl",
}


def clock() -> datetime:
    return AS_OF


def demo_request(demo_dir: Path, output: Path, **kwargs) -> ExtractionRequest:
    return ExtractionRequest(
        profile="demo", output_dir=output, source_dir=demo_dir.parent, **kwargs
    )


def run_demo(demo_dir: Path, output: Path, **kwargs):
    connector = FakeConnector(tables_from_fixture(demo_dir / "clean"))
    result = extract_batch(
        demo_request(demo_dir, output, **kwargs),
        mysql_settings=SETTINGS,
        mysql_connect=connector,
        clock=clock,
    )
    return result, connector


def run_full(small_dir: Path, output: Path, variant: str = "clean", **kwargs):
    connector = FakeConnector(tables_from_fixture(small_dir / variant))
    records = small_dir / variant / "rms" / "records.jsonl"
    with api_client(records, "small", variant) as client:
        result = extract_batch(
            ExtractionRequest(
                profile="small",
                variant=variant,
                output_dir=output,
                source_dir=small_dir.parent,
                **kwargs,
            ),
            mysql_settings=SMALL_SETTINGS,
            mysql_connect=connector,
            records_client=client,
            clock=clock,
        )
    return result, connector


def published(output: Path) -> list[str]:
    return sorted(p.name for p in output.iterdir()) if output.exists() else []


def counts(manifest: dict) -> dict[str, int]:
    return {entry["dataset"]: entry["row_count"] for entry in manifest["files"]}


# --- Demo ------------------------------------------------------------------


def test_demo_batch_has_exactly_three_inputs_and_a_manifest(
    demo_dir: Path, tmp_path: Path
) -> None:
    result, _ = run_demo(demo_dir, tmp_path)
    assert result.batch_id == "demo-20270101T101500Z"
    assert result.mode == "demo"
    assert {p.name for p in result.batch_dir.iterdir()} == DEMO_FILES
    assert counts(result.manifest) == {"departments": 2, "employees": 3, "documents": 4}
    assert result.verification.ok


def test_demo_manifest_content(demo_dir: Path, tmp_path: Path) -> None:
    result, _ = run_demo(demo_dir, tmp_path)
    manifest = json.loads((result.batch_dir / MANIFEST_FILE).read_text("utf-8"))
    assert manifest == result.manifest
    assert list(manifest) == [
        "schema_version",
        "batch_id",
        "run_id",
        "profile",
        "mode",
        "variant",
        "as_of_utc",
        "files",
    ]
    assert manifest["schema_version"] == 1
    assert manifest["profile"] == "demo" and manifest["mode"] == "demo"
    assert manifest["variant"] == "clean"
    assert manifest["as_of_utc"] == "2027-01-01T10:15:00Z"
    assert [e["dataset"] for e in manifest["files"]] == [
        "departments",
        "employees",
        "documents",
    ]
    assert [e["source_system"] for e in manifest["files"]] == ["EMS", "EMS", "DMS"]
    for entry in manifest["files"]:
        path = result.batch_dir / entry["file"]
        assert entry["bytes"] == path.stat().st_size
        assert entry["sha256"] == file_sha256(path)


def test_manifest_holds_no_paths_credentials_or_expected_answers(
    demo_dir: Path, tmp_path: Path
) -> None:
    result, _ = run_demo(demo_dir, tmp_path)
    text = (result.batch_dir / MANIFEST_FILE).read_text("utf-8")
    assert str(tmp_path) not in text and str(demo_dir) not in text
    for forbidden in (SYNTHETIC_PASSWORD, SETTINGS.user, "expected", "seed", "/"):
        assert forbidden not in text


def test_demo_csv_files_are_byte_identical_to_the_drop(
    demo_dir: Path, tmp_path: Path
) -> None:
    result, _ = run_demo(demo_dir, tmp_path)
    for name in ("departments.csv", "employees.csv"):
        source = demo_dir / "clean" / "ems" / name
        assert (result.batch_dir / name).read_bytes() == source.read_bytes()


def test_demo_documents_parquet_types_and_values(
    demo_dir: Path, tmp_path: Path
) -> None:
    result, connector = run_demo(demo_dir, tmp_path)
    table = pq.read_table(result.batch_dir / "documents.parquet")
    assert table.schema.equals(DOCUMENTS_SCHEMA, check_metadata=False)
    rows = {row["document_id"]: row for row in table.to_pylist()}
    assert list(rows) == ["DOC001", "DOC002", "DOC003", "DOC004"]
    assert rows["DOC001"]["owner_id"] == "EMP001"
    assert rows["DOC003"]["owner_id"] is None  # MISSING_OWNER stays null
    assert rows["DOC003"]["expiry_date"] is None
    assert rows["DOC001"]["expiry_date"] == date(2027, 12, 30)
    assert rows["DOC001"]["created_date"] == datetime(2026, 10, 31, 10, tzinfo=UTC)
    assert rows["DOC004"]["document_status"] == "ARCHIVED"
    assert rows["DOC002"]["current_version"] == 1
    # The database identity is confirmed, then only the documents table is
    # read: no versions in demo mode.
    assert connector.connection.statements == [
        "SELECT DATABASE()",
        "SELECT document_id, document_name, document_type, department_id, "
        "owner_id, created_date, updated_date, expiry_date, document_status, "
        "current_version, file_format, file_size_kb FROM documents "
        "ORDER BY document_id",
    ]


def test_demo_needs_no_rms_wms_or_versions(demo_dir: Path, tmp_path: Path) -> None:
    # A drop with EMS only: no WMS file, no RMS client, no versions table.
    source = tmp_path / "source"
    shutil.copytree(demo_dir / "clean" / "ems", source / "demo" / "clean" / "ems")
    tables = tables_from_fixture(demo_dir / "clean")
    assert "document_versions" not in tables
    result = extract_batch(
        ExtractionRequest(
            profile="demo", output_dir=tmp_path / "out", source_dir=source
        ),
        mysql_settings=SETTINGS,
        mysql_connect=FakeConnector(tables),
        records_client=None,
        clock=clock,
    )
    assert result.verification.ok
    assert result.rms_pages == 0


def test_demo_faulty_variant_is_refused(demo_dir: Path, tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="not available for profile demo"):
        extract_batch(
            demo_request(demo_dir, tmp_path, variant="faulty"),
            mysql_settings=SETTINGS,
            mysql_connect=never_connect,
        )
    assert published(tmp_path) == []


def test_published_batch_is_never_overwritten(demo_dir: Path, tmp_path: Path) -> None:
    first, _ = run_demo(demo_dir, tmp_path, batch_id="demo-replay")
    before = {p.name: p.read_bytes() for p in first.batch_dir.iterdir()}
    with pytest.raises(BatchExistsError, match="never overwritten"):
        run_demo(demo_dir, tmp_path, batch_id="demo-replay")
    assert {p.name: p.read_bytes() for p in first.batch_dir.iterdir()} == before
    assert published(tmp_path) == ["demo-replay"]


def test_each_attempt_gets_a_new_run_id(demo_dir: Path, tmp_path: Path) -> None:
    first, _ = run_demo(demo_dir, tmp_path, batch_id="demo-a")
    second, _ = run_demo(demo_dir, tmp_path, batch_id="demo-b")
    assert first.run_id != second.run_id
    # Same source and snapshot: identical data files, different manifests.
    for name in ("departments.csv", "employees.csv", "documents.parquet"):
        assert (first.batch_dir / name).read_bytes() == (
            second.batch_dir / name
        ).read_bytes()


@pytest.mark.parametrize("batch_id", ["../escape", "a/b", ".staging", "", "x" * 65])
def test_unsafe_batch_ids_are_refused_before_any_work(
    demo_dir: Path, tmp_path: Path, batch_id: str
) -> None:
    with pytest.raises(ValueError, match="Invalid batch ID"):
        extract_batch(
            demo_request(demo_dir, tmp_path, batch_id=batch_id),
            mysql_settings=SETTINGS,
            mysql_connect=never_connect,
        )
    assert published(tmp_path) == []


def test_missing_ems_drop_fails_before_connecting(tmp_path: Path) -> None:
    with pytest.raises(ExtractionError, match="departments not found"):
        extract_batch(
            ExtractionRequest(
                profile="demo", output_dir=tmp_path / "out", source_dir=tmp_path
            ),
            mysql_settings=SETTINGS,
            mysql_connect=never_connect,
        )
    assert published(tmp_path / "out") == []


def test_failed_extraction_leaves_nothing_behind(
    demo_dir: Path, tmp_path: Path
) -> None:
    def failing_connect(**kwargs):
        raise RuntimeError("synthetic connection failure")

    with pytest.raises(RuntimeError):
        extract_batch(
            demo_request(demo_dir, tmp_path),
            mysql_settings=SETTINGS,
            mysql_connect=failing_connect,
            clock=clock,
        )
    # No batch folder, no manifest and no leftover staging folder.
    assert published(tmp_path) == []


def test_empty_documents_table_is_not_published(demo_dir: Path, tmp_path: Path) -> None:
    with pytest.raises(ExtractionError, match="documents returned no records"):
        extract_batch(
            demo_request(demo_dir, tmp_path),
            mysql_settings=SETTINGS,
            mysql_connect=FakeConnector({"documents": []}),
            clock=clock,
        )
    assert published(tmp_path) == []


def test_chunked_demo_extraction_gives_identical_parquet(
    demo_dir: Path, tmp_path: Path
) -> None:
    one, connector = run_demo(demo_dir, tmp_path, batch_id="chunk-1", chunk_size=1)
    assert pq.ParquetFile(one.batch_dir / "documents.parquet").num_row_groups == 4
    assert connector.connection.fetch_sizes == [1, 1, 1, 1, 1]
    many, _ = run_demo(demo_dir, tmp_path, batch_id="chunk-1000")
    assert pq.read_table(one.batch_dir / "documents.parquet").equals(
        pq.read_table(many.batch_dir / "documents.parquet")
    )


# --- Full ------------------------------------------------------------------


def test_full_small_clean_batch_has_all_six_inputs(
    small_dir: Path, tmp_path: Path
) -> None:
    result, connector = run_full(small_dir, tmp_path)
    assert result.batch_id == "small-clean-20270101T101500Z"
    assert result.mode == "full"
    assert {p.name for p in result.batch_dir.iterdir()} == FULL_FILES
    assert counts(result.manifest) == {
        "departments": 10,
        "employees": 100,
        "documents": 1000,
        "document_versions": 2500,
        "records": 1000,
        "document_activities": 5000,
    }
    assert [e["source_system"] for e in result.manifest["files"]] == [
        "EMS",
        "EMS",
        "DMS",
        "DMS",
        "RMS",
        "WMS",
    ]
    assert result.rms_pages == 1 and result.rms_retries == 0
    assert result.verification.ok
    assert verify_batch(tmp_path, result.batch_id).ok
    # Both DMS tables were read from one consistent read-only snapshot.
    assert connector.connection.transaction == {
        "consistent_snapshot": True,
        "isolation_level": "REPEATABLE READ",
        "readonly": True,
    }
    assert connector.connection.rolled_back and connector.connection.closed
    assert not connector.connection.committed


def test_full_records_are_the_api_items_unchanged(
    small_dir: Path, tmp_path: Path
) -> None:
    result, _ = run_full(small_dir, tmp_path, page_size=250)
    assert result.rms_pages == 4
    source = small_dir / "clean" / "rms" / "records.jsonl"
    source_lines = source.read_text("utf-8").splitlines()
    extracted = (result.batch_dir / "records.jsonl").read_text("utf-8").splitlines()
    # The API serves records in (last_updated, record_id) order, so compare
    # as sets of identical lines: no value, key order or spelling changed.
    assert sorted(extracted) == sorted(source_lines)
    assert len(extracted) == len(set(extracted)) == 1000


def test_full_faulty_batch_preserves_source_faults(
    small_dir: Path, tmp_path: Path, small_expected_errors: dict
) -> None:
    result, _ = run_full(small_dir, tmp_path, variant="faulty", page_size=300)
    assert result.batch_id == "small-faulty-20270101T101500Z"
    assert result.verification.ok
    assert counts(result.manifest)["document_versions"] == 2499  # version gap
    assert counts(result.manifest)["document_activities"] == 5001  # duplicate event

    wms = small_dir / "faulty" / "wms" / "document_activities.jsonl"
    activities = result.batch_dir / "document_activities.jsonl"
    assert activities.read_bytes() == wms.read_bytes()
    lines = activities.read_text("utf-8").splitlines()
    assert len(lines) - len(set(lines)) == 1  # the duplicated event is kept
    assert all(isinstance(json.loads(line)["details"], dict) for line in lines)

    records = [
        json.loads(line)
        for line in (result.batch_dir / "records.jsonl").read_text("utf-8").splitlines()
    ]
    by_rule = {e["expected_rule"]: e for e in small_expected_errors["faults"]}
    invalid = by_rule["INVALID_DATE"]
    record = next(r for r in records if r["document_id"] == invalid["document_id"])
    assert record["retention_end_date"].endswith("-02-30")
    missing = by_rule["MISSING_RMS"]["document_id"]
    assert missing not in {r["document_id"] for r in records}
    orphan = by_rule["MISSING_DMS"]["document_id"]
    assert orphan in {r["document_id"] for r in records}


def test_full_documents_parquet_keeps_types_nulls_and_precision(
    small_dir: Path, tmp_path: Path
) -> None:
    result, _ = run_full(small_dir, tmp_path, variant="faulty")
    table = pq.read_table(result.batch_dir / "documents.parquet")
    assert table.schema.field("created_date").type == pa.timestamp("us", tz="UTC")
    assert table.schema.field("current_version").type == pa.int32()
    assert table.schema.field("file_size_kb").type == pa.int64()
    source = {
        row["document_id"]: row
        for row in map(
            json.loads,
            (small_dir / "faulty" / "dms" / "documents.jsonl")
            .read_text("utf-8")
            .splitlines(),
        )
    }
    for row in table.to_pylist():
        original = source[row["document_id"]]
        assert row["owner_id"] == original["owner_id"]
        stamp = row["updated_date"].strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        assert stamp == original["updated_date"]  # microseconds survive
    assert any(row["owner_id"] is None for row in table.to_pylist())
    versions = pq.read_table(result.batch_dir / "document_versions.parquet")
    assert versions.column("version_id").to_pylist() == sorted(
        versions.column("version_id").to_pylist()
    )


def small_request(small_dir: Path, output: Path, **kwargs) -> ExtractionRequest:
    return ExtractionRequest(
        profile="small", output_dir=output, source_dir=small_dir.parent, **kwargs
    )


def small_records(small_dir: Path, variant: str = "clean") -> Path:
    return small_dir / variant / "rms" / "records.jsonl"


# --- Source-profile verification ---------------------------------------------


@pytest.mark.parametrize(
    ("profile", "database"),
    [
        ("demo", "document_management_small_db"),
        ("demo", "other_db"),
        ("small", "document_management_db"),  # where the demo rows live
        ("small", "other_db"),
        ("scale", "document_management_small_db"),
    ],
)
def test_profile_must_use_its_bound_database_before_connecting(
    demo_dir: Path, small_dir: Path, tmp_path: Path, profile: str, database: str
) -> None:
    source = demo_dir.parent if profile == "demo" else small_dir.parent
    settings = SMALL_SETTINGS.__class__(
        "127.0.0.1", 3306, database, "synthetic_user", SYNTHETIC_PASSWORD
    )
    # No RMS call either: the client would fail the test if used.
    with pytest.raises(ExtractionError, match="is extracted only from MySQL database"):
        extract_batch(
            ExtractionRequest(profile=profile, output_dir=tmp_path, source_dir=source),
            mysql_settings=settings,
            mysql_connect=never_connect,
            records_client=object(),  # type: ignore[arg-type]
        )
    assert published(tmp_path) == []


def test_demo_database_is_never_read_for_a_small_batch(
    small_dir: Path, demo_dir: Path, tmp_path: Path
) -> None:
    # The .env default still points at the demo database: the small batch is
    # refused before MySQL or the API is contacted.
    with api_client(small_records(small_dir)) as client:
        with pytest.raises(ExtractionError, match="MYSQL_DATABASE=document_management"):
            extract_batch(
                small_request(small_dir, tmp_path),
                mysql_settings=SETTINGS,
                mysql_connect=never_connect,
                records_client=client,
            )
    assert published(tmp_path) == []


def test_misrouted_mysql_connection_is_refused(small_dir: Path, tmp_path: Path) -> None:
    # Configured for the small database, but the server reports another one.
    connector = FakeConnector(
        tables_from_fixture(small_dir / "clean"),
        reported_database="document_management_db",
    )
    with api_client(small_records(small_dir)) as client:
        with pytest.raises(ExtractionError, match="unexpected MySQL database"):
            extract_batch(
                small_request(small_dir, tmp_path),
                mysql_settings=SMALL_SETTINGS,
                mysql_connect=connector,
                records_client=client,
                clock=clock,
            )
    # The identity query is the only statement run; no table was read.
    assert connector.connection.statements == ["SELECT DATABASE()"]
    assert connector.connection.closed
    assert published(tmp_path) == []


@pytest.mark.parametrize(
    ("served", "requested", "message"),
    [
        (("small", "clean"), "faulty", "serves fixture small/clean, but small/faulty"),
        (("small", "faulty"), "clean", "serves fixture small/faulty, but small/clean"),
        (("scale", "clean"), "clean", "serves fixture scale/clean, but small/clean"),
        ((None, None), "clean", "does not report its fixture profile and variant"),
        (("huge", "weird"), "clean", "serves fixture other/other"),
    ],
)
def test_rms_fixture_identity_is_checked_before_any_extraction(
    small_dir: Path,
    tmp_path: Path,
    served: tuple,
    requested: str,
    message: str,
) -> None:
    with api_client(small_records(small_dir), *served) as client:
        with pytest.raises(ExtractionError, match=message):
            extract_batch(
                small_request(small_dir, tmp_path, variant=requested),
                mysql_settings=SMALL_SETTINGS,
                mysql_connect=never_connect,  # refused before MySQL is contacted
                records_client=client,
            )
    assert published(tmp_path) == []


# --- Overlap is informational ----------------------------------------------------


def test_overlap_is_reported_but_never_blocks_a_batch(
    small_dir: Path, tmp_path: Path
) -> None:
    # RMS serves only 100 of the 1,000 registrations. That is a large source
    # fault, not a different profile: the batch is published and Silver will
    # report the missing registrations.
    subset = tmp_path / "subset.jsonl"
    lines = small_records(small_dir).read_text("utf-8")
    subset.write_text("".join(lines.splitlines(keepends=True)[:100]), "utf-8")
    with api_client(subset) as client:
        result = extract_batch(
            small_request(small_dir, tmp_path / "out"),
            mysql_settings=SMALL_SETTINGS,
            mysql_connect=FakeConnector(tables_from_fixture(small_dir / "clean")),
            records_client=client,
            clock=clock,
        )
    assert result.verification.ok
    assert counts(result.manifest)["records"] == 100
    assert "DMS documents with an RMS record: 100/1000 (10.0%)" in result.overlap


def test_faulty_overlap_figures_show_the_injected_faults(
    small_dir: Path, tmp_path: Path
) -> None:
    result, _ = run_full(small_dir, tmp_path, variant="faulty")
    # One orphan record and one missing registration (section 13 faults).
    assert "RMS records whose document_id is in DMS documents: 999/1000 (99.9%)" in (
        result.overlap
    )
    assert "DMS documents with an RMS record: 999/1000 (99.9%)" in result.overlap


def test_full_mode_requires_the_wms_drop_before_connecting(
    small_dir: Path, tmp_path: Path
) -> None:
    source = tmp_path / "source" / "small" / "clean"
    shutil.copytree(small_dir / "clean" / "ems", source / "ems")
    with pytest.raises(ExtractionError, match="document_activities not found"):
        extract_batch(
            ExtractionRequest(
                profile="small",
                output_dir=tmp_path / "out",
                source_dir=tmp_path / "source",
            ),
            mysql_settings=SMALL_SETTINGS,
            mysql_connect=never_connect,
            # The API serves the right fixture; the local WMS file is missing.
            records_client=RecordsClient(
                API_URL,
                ScriptedSession({"health": [healthy()]}),  # type: ignore[arg-type]
            ),
        )


def test_full_mode_without_records_client_is_refused(
    small_dir: Path, tmp_path: Path
) -> None:
    with pytest.raises(ValueError, match="RMS records client"):
        extract_batch(
            ExtractionRequest(
                profile="small", output_dir=tmp_path, source_dir=small_dir.parent
            ),
            mysql_settings=SETTINGS,
            mysql_connect=never_connect,
        )


def test_unavailable_rms_api_publishes_nothing(small_dir: Path, tmp_path: Path) -> None:
    # The API has no fixture, so /health keeps returning 503 until retries run out.
    with api_client(tmp_path / "missing.jsonl") as client:
        with pytest.raises(ExtractionError, match="HTTP 503"):
            extract_batch(
                small_request(small_dir, tmp_path / "out"),
                mysql_settings=SMALL_SETTINGS,
                mysql_connect=never_connect,
                records_client=client,
                clock=clock,
            )
    assert published(tmp_path / "out") == []
