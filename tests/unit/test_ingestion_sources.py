"""DMS MySQL extraction and EMS/WMS file extraction, with synthetic inputs.

MySQL is a fake connection: no database is contacted and no setting is read.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion.batch import ExtractionError
from ingestion.contracts import DATASETS, DOCUMENT_VERSIONS_SCHEMA, DOCUMENTS_SCHEMA
from ingestion.dms import extract_dms, select_statement
from ingestion.files import extract_csv, extract_jsonl
from tests.unit.ingestion_support import SETTINGS, SYNTHETIC_PASSWORD, FakeConnector


def document_row(number: int, **changes) -> tuple:
    row = {
        "document_id": f"DOC{number:06d}",
        "document_name": f"Synthetic document {number}",
        "document_type": "POLICY",
        "department_id": "DEP001",
        "owner_id": "EMP00001",
        "created_date": datetime(2025, 1, 2, 3, 4, 5, 123456),
        "updated_date": datetime(2025, 6, 7, 8, 9, 10, 999999),
        "expiry_date": date(2030, 1, 1),
        "document_status": "ACTIVE",
        "current_version": 2,
        "file_format": "PDF",
        "file_size_kb": 2**40,  # BIGINT beyond 32 bits
    } | changes
    return tuple(row[name] for name in DATASETS["documents"].fields)


def version_row(number: int, document: int, version: int, **changes) -> tuple:
    row = {
        "version_id": f"VER{number:07d}",
        "document_id": f"DOC{document:06d}",
        "version_number": version,
        "modified_by": "EMP00002",
        "modified_date": datetime(2025, 3, 4, 5, 6, 7, 1),
        "file_size_kb": 0,
        "change_description": None,
    } | changes
    return tuple(row[name] for name in DATASETS["document_versions"].fields)


# --- DMS ---------------------------------------------------------------------


def test_select_statements_are_fixed_explicit_and_ordered() -> None:
    assert select_statement("document_versions") == (
        "SELECT version_id, document_id, version_number, modified_by, "
        "modified_date, file_size_kb, change_description FROM document_versions "
        "ORDER BY version_id"
    )
    assert "*" not in select_statement("documents")


@pytest.mark.parametrize(
    "name", ["records", "documents; DROP TABLE documents", "mysql.user", ""]
)
def test_tables_outside_the_allowlist_are_refused_before_connecting(
    tmp_path: Path, name: str
) -> None:
    connector = FakeConnector({})
    with pytest.raises(ValueError, match="not an allowlisted DMS table"):
        extract_dms(SETTINGS, connector, [name], tmp_path, 10)
    assert connector.calls == 0


def test_read_only_snapshot_and_connection_settings(tmp_path: Path) -> None:
    connector = FakeConnector(
        {"documents": [document_row(1)], "document_versions": [version_row(1, 1, 1)]}
    )
    extract_dms(SETTINGS, connector, ["documents", "document_versions"], tmp_path, 10)
    connection = connector.connection
    assert connection.transaction == {
        "consistent_snapshot": True,
        "isolation_level": "REPEATABLE READ",
        "readonly": True,
    }
    assert all(s.startswith("SELECT ") for s in connection.statements)
    # The identity check, then one query per table.
    assert connection.statements[0] == "SELECT DATABASE()"
    assert len(connection.statements) == 3
    assert connection.rolled_back and connection.closed and not connection.committed
    assert all(cursor.closed for cursor in connection.cursors)
    # Table reads stream from unbuffered cursors; the identity query does not.
    assert all(not cursor.buffered for cursor in connection.cursors[1:])
    kwargs = connection.connect_kwargs
    assert kwargs["autocommit"] is False and kwargs["time_zone"] == "+00:00"
    assert kwargs["password"] == SYNTHETIC_PASSWORD  # passed, never printed


def test_parquet_types_nulls_and_microseconds(tmp_path: Path) -> None:
    connector = FakeConnector(
        {
            "documents": [
                document_row(1),
                document_row(2, owner_id=None, expiry_date=None),
            ],
            "document_versions": [
                version_row(1, 1, 1, change_description="Első változat — ✓"),
                version_row(2, 1, 2),
            ],
        }
    )
    results = extract_dms(
        SETTINGS, connector, ["documents", "document_versions"], tmp_path, 10
    )
    documents = pq.read_table(tmp_path / "documents.parquet")
    assert documents.schema.equals(DOCUMENTS_SCHEMA, check_metadata=False)
    rows = documents.to_pylist()
    assert rows[0]["created_date"] == datetime(2025, 1, 2, 3, 4, 5, 123456, tzinfo=UTC)
    assert rows[0]["file_size_kb"] == 2**40
    assert rows[0]["expiry_date"] == date(2030, 1, 1)
    assert rows[1]["owner_id"] is None and rows[1]["expiry_date"] is None
    versions = pq.read_table(tmp_path / "document_versions.parquet")
    assert versions.schema.equals(DOCUMENT_VERSIONS_SCHEMA, check_metadata=False)
    assert versions.column("change_description").to_pylist() == [
        "Első változat — ✓",
        None,
    ]
    assert results["documents"].row_count == 2
    assert results["document_versions"].row_count == 2
    assert results["documents"].owner_ids == {"EMP00001": 1}


def test_leading_zero_ids_stay_strings(tmp_path: Path) -> None:
    connector = FakeConnector({"documents": [document_row(7, department_id="007")]})
    extract_dms(SETTINGS, connector, ["documents"], tmp_path, 10)
    table = pq.read_table(tmp_path / "documents.parquet")
    assert table.column("document_id").to_pylist() == ["DOC000007"]
    assert table.column("department_id").to_pylist() == ["007"]


def test_bytes_from_the_connector_are_decoded_as_utf8(tmp_path: Path) -> None:
    connector = FakeConnector(
        {"documents": [document_row(1, document_name="Pólicy".encode())]}
    )
    extract_dms(SETTINGS, connector, ["documents"], tmp_path, 10)
    table = pq.read_table(tmp_path / "documents.parquet")
    assert table.column("document_name").to_pylist() == ["Pólicy"]


@pytest.mark.parametrize("chunk_size", [1, 2, 3, 7, 1000])
def test_chunked_reads_give_identical_output(tmp_path: Path, chunk_size: int) -> None:
    rows = [document_row(n) for n in range(1, 8)]
    connector = FakeConnector({"documents": rows})
    target = tmp_path / str(chunk_size)
    target.mkdir()
    extract_dms(SETTINGS, connector, ["documents"], target, chunk_size)
    parquet = pq.ParquetFile(target / "documents.parquet")
    assert parquet.metadata.num_rows == 7
    assert parquet.num_row_groups == -(-7 // chunk_size)
    assert set(connector.connection.fetch_sizes) == {chunk_size}
    table = parquet.read()
    assert table.column("document_id").to_pylist() == [
        f"DOC{n:06d}" for n in range(1, 8)
    ]
    assert table.equals(
        pa.Table.from_pylist(
            [dict(zip(DOCUMENTS_SCHEMA.names, row, strict=True)) for row in rows],
            schema=DOCUMENTS_SCHEMA,
        )
    )


@pytest.mark.parametrize("chunk_size", [0, 100_001])
def test_chunk_size_bounds(tmp_path: Path, chunk_size: int) -> None:
    with pytest.raises(ValueError, match="chunk_size"):
        extract_dms(SETTINGS, FakeConnector({}), ["documents"], tmp_path, chunk_size)


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"current_version": "two"}, "current_version: value does not match"),
        ({"file_size_kb": 2**63}, "file_size_kb: value does not match"),
        ({"document_id": None}, "document_id: unexpected NULL"),
        ({"created_date": "2025-01-01"}, "created_date: value does not match"),
        (
            {"updated_date": datetime(2025, 1, 1, tzinfo=UTC)},
            "expected naive UTC DATETIME",
        ),
    ],
)
def test_values_that_break_the_contract_fail_the_extraction(
    tmp_path: Path, changes: dict, message: str
) -> None:
    connector = FakeConnector({"documents": [document_row(1, **changes)]})
    with pytest.raises(ExtractionError, match=message):
        extract_dms(SETTINGS, connector, ["documents"], tmp_path, 10)
    assert connector.connection.rolled_back and connector.connection.closed


def test_connection_is_closed_when_a_query_fails(tmp_path: Path) -> None:
    connector = FakeConnector({})  # the fake refuses unknown tables
    with pytest.raises(AssertionError):
        extract_dms(SETTINGS, connector, ["documents"], tmp_path, 10)
    assert connector.connection.rolled_back and connector.connection.closed


# --- EMS CSV -------------------------------------------------------------------

DEPARTMENT_HEADER = ",".join(DATASETS["departments"].fields)


def write_bytes(path: Path, data: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def test_csv_is_copied_byte_for_byte_with_quoted_multiline_fields(
    tmp_path: Path,
) -> None:
    data = (
        f"{DEPARTMENT_HEADER}\r\n"
        'DEP001,"Claims, North","Line one\r\nline two",,Mumbai,ACTIVE,'
        "2020-01-01,2026-01-01T00:00:00.000000Z\r\n"
        '007,"Quote ""here""",Unit,EMP00001,Pune,ACTIVE,'
        "2020-01-01,2026-01-01T00:00:00.000000Z\r\n"
    ).encode()
    source = write_bytes(tmp_path / "in" / "departments.csv", data)
    result = extract_csv("departments", source, tmp_path / "out.csv", 1)
    assert (tmp_path / "out.csv").read_bytes() == data
    assert result.row_count == 2  # the multiline field is one record
    assert result.keys["department_id"] == {"DEP001", "007"}  # leading zeroes kept


def test_csv_empty_fields_and_no_trailing_newline_are_preserved(
    tmp_path: Path,
) -> None:
    data = f"{DEPARTMENT_HEADER}\nDEP001,,,,,,,".encode()
    source = write_bytes(tmp_path / "in.csv", data)
    result = extract_csv("departments", source, tmp_path / "out.csv", 10)
    assert (tmp_path / "out.csv").read_bytes() == data
    assert result.row_count == 1


@pytest.mark.parametrize(
    "data",
    [
        b"department_id,department_name\nDEP001,x\n",  # wrong header
        b"",  # empty file
        ("\ufeff" + DEPARTMENT_HEADER + "\n").encode(),  # BOM changes the header
        (DEPARTMENT_HEADER + "\nDEP001,\xff\n").encode("latin-1"),  # not UTF-8
        (DEPARTMENT_HEADER + "\n" + ",".join(["x"] * 9) + "\n").encode(),  # 9 fields
    ],
    ids=["header", "empty", "bom", "latin-1", "extra-field"],
)
def test_structurally_invalid_csv_fails(tmp_path: Path, data: bytes) -> None:
    source = write_bytes(tmp_path / "in.csv", data)
    with pytest.raises(ExtractionError, match="departments.csv"):
        extract_csv("departments", source, tmp_path / "out.csv", 10)


def test_csv_error_messages_do_not_quote_source_content(tmp_path: Path) -> None:
    data = (DEPARTMENT_HEADER + "\n" + ",".join(["SECRET-VALUE"] * 9) + "\n").encode()
    source = write_bytes(tmp_path / "in.csv", data)
    with pytest.raises(ExtractionError) as caught:
        extract_csv("departments", source, tmp_path / "out.csv", 10)
    assert "SECRET-VALUE" not in str(caught.value)


def test_missing_csv_source_is_reported_without_absolute_paths(tmp_path: Path) -> None:
    with pytest.raises(ExtractionError) as caught:
        extract_csv(
            "employees", tmp_path / "x" / "ems" / "employees.csv", tmp_path / "o", 10
        )
    assert "employees.csv" in str(caught.value)
    assert str(tmp_path) not in str(caught.value)


# --- WMS JSON Lines ------------------------------------------------------------


def activity(number: int, **changes) -> dict:
    return {
        "activity_id": f"ACT{number:07d}",
        "document_id": "DOC000001",
        "workflow_id": None,
        "version_number": 1,
        "activity_type": "VIEWED",
        "performed_by": "EMP00001",
        "activity_timestamp": "2025-01-01T00:00:00.000001Z",
        "details": {"previous_status": None, "new_status": None, "comments": "ok"},
    } | changes


def test_jsonl_nested_details_duplicates_and_spacing_are_preserved(
    tmp_path: Path,
) -> None:
    nested = activity(
        2,
        details={
            "previous_status": "DRAFT",
            "new_status": "PENDING",
            "comments": 'Línea — "quoted"',
            "extra": {"deep": [1, 2]},
        },
    )
    lines = [
        json.dumps(activity(1)),  # spaced separators, unlike the generator
        json.dumps(nested, ensure_ascii=False, separators=(",", ":")),
        json.dumps(nested, ensure_ascii=False, separators=(",", ":")),  # duplicate
        json.dumps(activity(3, version_number="1", extra_field=True)),  # fault kept
    ]
    data = ("\n".join(lines) + "\n").encode()
    source = write_bytes(tmp_path / "in.jsonl", data)
    result = extract_jsonl("document_activities", source, tmp_path / "out.jsonl")
    assert (tmp_path / "out.jsonl").read_bytes() == data
    assert result.row_count == 4
    assert result.keys["document_id"] == {"DOC000001"}


def test_jsonl_without_trailing_newline_is_preserved(tmp_path: Path) -> None:
    data = json.dumps(activity(1)).encode()
    source = write_bytes(tmp_path / "in.jsonl", data)
    result = extract_jsonl("document_activities", source, tmp_path / "out.jsonl")
    assert (tmp_path / "out.jsonl").read_bytes() == data
    assert result.row_count == 1


@pytest.mark.parametrize(
    ("data", "message"),
    [
        (b'{"a": 1}\n[1, 2]\n', "line 2 is not a JSON object"),
        (b'{"a": 1}\n{"a": \n', "line 2 is not valid UTF-8 JSON"),
        (b'{"a": 1}\n\n{"a": 2}\n', "line 2 is not valid UTF-8 JSON"),
        (b'{"a": "\xff"}\n', "line 1 is not valid UTF-8 JSON"),
        (b'"text"\n', "line 1 is not a JSON object"),
    ],
    ids=["array", "truncated", "blank-line", "not-utf8", "string"],
)
def test_structurally_invalid_jsonl_fails(
    tmp_path: Path, data: bytes, message: str
) -> None:
    source = write_bytes(tmp_path / "in.jsonl", data)
    with pytest.raises(ExtractionError, match=message):
        extract_jsonl("document_activities", source, tmp_path / "out.jsonl")


def test_parquet_schema_contract_uses_utc_microseconds() -> None:
    for schema in (DOCUMENTS_SCHEMA, DOCUMENT_VERSIONS_SCHEMA):
        for field in schema:
            if pa.types.is_timestamp(field.type):
                assert field.type == pa.timestamp("us", tz="UTC")


@pytest.mark.parametrize(
    "reported", ["document_management_db", None, b"document_management_small_db "]
)
def test_connected_database_must_be_the_configured_one(
    tmp_path: Path, reported
) -> None:
    connector = FakeConnector(
        {"documents": [document_row(1)]}, reported_database=reported
    )
    settings = SETTINGS.__class__(
        "127.0.0.1", 3306, "document_management_small_db", "u", SYNTHETIC_PASSWORD
    )
    with pytest.raises(ExtractionError, match="unexpected MySQL database"):
        extract_dms(settings, connector, ["documents"], tmp_path, 10)
    assert connector.connection.statements == ["SELECT DATABASE()"]
    assert connector.connection.transaction is None  # no snapshot was opened
    assert connector.connection.closed
    assert not (tmp_path / "documents.parquet").exists()


def test_connected_database_reported_as_bytes_is_accepted(tmp_path: Path) -> None:
    connector = FakeConnector(
        {"documents": [document_row(1)]}, reported_database=b"document_management_db"
    )
    extract_dms(SETTINGS, connector, ["documents"], tmp_path, 10)
    assert (tmp_path / "documents.parquet").exists()
