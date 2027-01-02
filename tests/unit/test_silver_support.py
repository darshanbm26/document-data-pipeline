"""Silver rules, preflight decisions and replay semantics (T7, local only).

These tests exercise ``notebooks/silver_support.py`` without Spark, Delta or
Databricks:

- row rules and set rules through the reference engine (``run_reference``),
  on small synthetic Bronze rows built with ``synthetic_bronze_rows``;
- the fixture expectations through the real chain: generator (T3) ->
  extractor (T5) -> Bronze reader (T6) -> Silver reference engine, all in
  temporary folders;
- preflight and namespace isolation against an in-memory store.

They prove the rules and decisions only. The Spark compilation of the same
rules (``silver_spark.py``) is checked in Databricks by the notebook's engine
self-check and by the runbook's verification SQL.
"""

from __future__ import annotations

import json
from collections import Counter
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest

from ingestion.pipeline import ExtractionRequest, extract_batch
from notebooks import bronze_support as bs
from notebooks import silver_support as ss
from tests.unit.ingestion_support import (
    SETTINGS,
    SMALL_SETTINGS,
    FakeConnector,
    api_client,
    tables_from_fixture,
)

AS_OF = datetime(2027, 1, 1, 10, 15, tzinfo=UTC)
LOADED_AT = datetime(2027, 1, 2, 9, 0, tzinfo=UTC)
RUN_UTC = datetime(2027, 1, 3, 8, 0, tzinfo=UTC)
RUN_A, RUN_B, RUN_C = "a" * 32, "b" * 32, "c" * 32
T1 = "2026-01-01T00:00:00.000000Z"
T2 = "2026-02-01T00:00:00.000000Z"
ALL = ss.DATASET_ORDER
DEMO = bs.MODE_DATASETS[bs.DEMO_MODE]


# --- Builders ----------------------------------------------------------------------


def dep(i: str = "D1", **kw: Any) -> dict[str, Any]:
    return {
        "department_id": i,
        "department_name": "Claims",
        "business_unit": "General",
        "department_head_id": "",
        "location": "Pune",
        "department_status": "ACTIVE",
        "created_date": "2020-01-01",
        "last_updated": T1,
        **kw,
    }


def emp(i: str = "E1", **kw: Any) -> dict[str, Any]:
    return {
        "employee_id": i,
        "employee_name": "Test Person",
        "department_id": "D1",
        "designation": "Analyst",
        "location": "Pune",
        "joining_date": "2020-01-01",
        "employment_status": "ACTIVE",
        "exit_date": "",
        "last_updated": T1,
        **kw,
    }


def ts(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def doc(i: str = "DOC1", **kw: Any) -> dict[str, Any]:
    return {
        "document_id": i,
        "document_name": "Policy",
        "document_type": "POLICY",
        "department_id": "D1",
        "owner_id": "E1",
        "created_date": ts(T1),
        "updated_date": ts(T1),
        "expiry_date": None,
        "document_status": "ACTIVE",
        "current_version": 1,
        "file_format": "PDF",
        "file_size_kb": 10,
        **kw,
    }


def ver(i: str, document_id: str = "DOC1", number: int = 1, **kw: Any) -> dict:
    return {
        "version_id": i,
        "document_id": document_id,
        "version_number": number,
        "modified_by": "E1",
        "modified_date": ts(T1),
        "file_size_kb": 10,
        "change_description": None,
        **kw,
    }


def rec(i: str = "R1", document_id: str = "DOC1", **kw: Any) -> dict[str, Any]:
    return {
        "record_id": i,
        "document_id": document_id,
        "retention_years": 5,
        "classification": "INTERNAL",
        "archive_status": "ACTIVE",
        "legal_hold": False,
        "retention_start_date": "2026-01-01",
        "retention_end_date": "2031-01-01",
        "last_updated": T1,
        **kw,
    }


def act(i: str = "A1", **kw: Any) -> dict[str, Any]:
    return {
        "activity_id": i,
        "document_id": "DOC1",
        "workflow_id": "WF1",
        "version_number": 1,
        "activity_type": "SUBMITTED",
        "performed_by": "E1",
        "activity_timestamp": T1,
        "details": {
            "previous_status": "DRAFT",
            "new_status": "PENDING",
            "comments": "c",
        },
        **kw,
    }


def batch(batch_id: str = "b1", **datasets: list[dict[str, Any]]) -> dict:
    return {
        name: ss.synthetic_bronze_rows(name, rows, batch_id)
        for name, rows in datasets.items()
    }


def run(
    inputs: dict,
    existing: ss.SilverResult | None = None,
    datasets: tuple[str, ...] | None = None,
    run_id: str = RUN_A,
) -> ss.SilverResult:
    names = datasets or tuple(d for d in ALL if d in inputs)
    return ss.run_reference(
        inputs,
        existing.tables if existing else {},
        existing.quarantine if existing else [],
        names,
        run_id,
        RUN_UTC,
    )


def base(**extra: list[dict[str, Any]]) -> dict:
    """A valid department, employee and document plus any extra datasets."""
    datasets = {"departments": [dep()], "employees": [emp()], "documents": [doc()]}
    datasets.update(extra)
    return batch(**datasets)


def by_key(result: ss.SilverResult, dataset: str) -> dict[str, dict[str, Any]]:
    key = ss.DATASETS[dataset].key[0]
    return {row[key]: row for row in result.tables[dataset]}


def reasons(result: ss.SilverResult, dataset: str) -> dict[Any, list[str]]:
    return {
        q["business_key"]: q["reason_codes"]
        for q in result.quarantine
        if q["dataset"] == dataset
    }


def one_row(dataset: str, row: dict[str, Any]) -> ss.Prepared:
    return ss.prepare_row(dataset, ss.synthetic_bronze_rows(dataset, [row])[0])


# --- Contract ----------------------------------------------------------------------


def test_silver_tables_keep_section_3_fields_then_flags_and_lineage() -> None:
    for dataset in ALL:
        names = [n for n, _ in ss.silver_columns(dataset)]
        source = [f for f in bs.DATASETS[dataset].fields if f != "details"]
        assert [n for n in names if n in source] == source
        assert names[-6:] == [
            "warning_codes",
            "batch_id",
            "source_system",
            "source_file",
            "source_row_position",
            "silver_run_id",
        ]
    assert "owner_flag" in dict(ss.silver_columns("documents"))
    assert (
        dict(ss.silver_columns("document_versions"))["is_latest_version"] == "boolean"
    )
    activities = [n for n, _ in ss.silver_columns("document_activities")]
    assert "details" not in activities
    assert {"previous_status", "new_status", "comments"} <= set(activities)


def test_silver_types_are_typed_dates_timestamps_and_numbers() -> None:
    types = dict(ss.silver_columns("records"))
    assert types["retention_years"] == "int"
    assert types["legal_hold"] == "boolean"
    assert types["retention_end_date"] == "date"
    assert types["last_updated"] == "timestamp"
    assert dict(ss.silver_columns("employees"))["exit_date"] == "date"
    assert dict(ss.silver_columns("documents"))["file_size_kb"] == "bigint"


def test_rule_fields_exist_and_datasets_follow_dependency_order() -> None:
    assert ss.DATASET_ORDER == (
        "departments",
        "employees",
        "documents",
        "document_versions",
        "records",
        "document_activities",
    )
    for spec in ss.DATASETS.values():
        names = {f.name for f in spec.fields}
        assert set(spec.key) <= names
        assert spec.order_by is None or spec.order_by in names
        for rule in spec.rules:
            assert rule.field in names and (rule.other is None or rule.other in names)
        assert set(bs.DATASETS[spec.name].fields) == names


# --- Parameters --------------------------------------------------------------------


def raw_params(**changes: str) -> dict[str, str]:
    values = {
        "catalog": "workspace",
        "schema_mapping": '{"bronze":"bronze","silver":"silver","audit":"audit"}',
        "profile": "demo",
        "batch_id": "demo-live-001",
        "reporting_date": "2026-12-30",
        "table_prefix": "",
        "run_id": "",
    }
    values.update(changes)
    return values


def test_parameters_build_quoted_names_and_a_new_run_id() -> None:
    params, errors = ss.parse_parameters(raw_params(), lambda: RUN_A)
    assert not errors and params is not None
    assert params.run_id == RUN_A
    assert params.datasets == DEMO
    assert params.bronze_table("documents") == "`workspace`.`bronze`.`documents`"
    assert params.silver_table("documents") == "`workspace`.`silver`.`documents`"
    assert params.run_table == "`workspace`.`audit`.`silver_runs`"
    assert params.namespace == "workspace.silver."
    small, _ = ss.parse_parameters(
        raw_params(profile="small", run_id=RUN_B, table_prefix="ddp_"), lambda: RUN_A
    )
    assert small is not None and small.run_id == RUN_B and small.datasets == ALL
    assert small.silver_table("quarantine_records").endswith("`ddp_quarantine_records`")


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"catalog": "work space"}, "catalog"),
        ({"schema_mapping": '{"bronze":"bronze","audit":"audit"}'}, "silver"),
        ({"schema_mapping": "not json"}, "JSON object"),
        (
            {"schema_mapping": '{"bronze":"b","silver":"b","audit":"a"}'},
            "must differ",
        ),
        ({"schema_mapping": '{"bronze":"b","silver":"s;drop","audit":"a"}'}, "silver"),
        ({"profile": "medium"}, "profile"),
        ({"batch_id": "../x"}, "batch_id"),
        ({"reporting_date": "2026-12-3"}, "reporting_date"),
        ({"table_prefix": "a-b"}, "table_prefix"),
        ({"run_id": "XYZ"}, "run_id"),
    ],
)
def test_invalid_parameters_are_refused(changes: dict, message: str) -> None:
    params, errors = ss.parse_parameters(raw_params(**changes), lambda: RUN_A)
    assert params is None
    assert any(message in error for error in errors), errors


# --- Conversions -------------------------------------------------------------------


def test_identifiers_are_trimmed_but_never_reformatted() -> None:
    row = one_row("employees", emp(" E0007 \t"))
    assert row.values["employee_id"] == "E0007"
    assert row.key_text == "E0007"
    leading = one_row("documents", doc("0001"))
    assert leading.values["document_id"] == "0001"


def test_statuses_and_hr_aliases_are_normalized() -> None:
    assert (
        one_row("employees", emp(employment_status=" resigned ")).values[
            "employment_status"
        ]
        == "RESIGNED"
    )
    assert (
        one_row("documents", doc(document_status="Archived")).values["document_status"]
        == "ARCHIVED"
    )
    assert (
        one_row("departments", dep(department_name=" human   RESOURCES ")).values[
            "department_name"
        ]
        == "HR"
    )
    assert (
        one_row("departments", dep(department_name="Health HR")).values[
            "department_name"
        ]
        == "Health HR"
    )
    assert (
        one_row("records", rec(archive_status=" archived ")).values["archive_status"]
        == "ARCHIVED"
    )


def test_unknown_status_is_rejected() -> None:
    assert one_row("departments", dep(department_status="CLOSED")).reasons == [
        ss.INVALID_STATUS
    ]
    assert one_row("documents", doc(document_status="RETIRED")).reasons == [
        ss.INVALID_STATUS
    ]
    assert one_row("employees", emp(employment_status="ON LEAVE")).reasons == [
        ss.INVALID_STATUS
    ]


def test_dates_and_timestamps_parse_strictly_in_utc() -> None:
    row = one_row("employees", emp(last_updated="2026-07-25T14:55:59.844748Z"))
    assert row.values["last_updated"] == datetime(
        2026, 7, 25, 14, 55, 59, 844748, tzinfo=UTC
    )
    assert row.values["joining_date"] == date(2020, 1, 1)
    offset = one_row("employees", emp(last_updated="2026-07-25T14:55:59+00:00"))
    assert offset.values["last_updated"] == datetime(
        2026, 7, 25, 14, 55, 59, tzinfo=UTC
    )
    for bad in (
        "2026-07-25T14:55:59+05:30",
        "2026-07-25 14:55:59Z",
        "2026-13-01T00:00:00Z",
    ):
        assert one_row("employees", emp(last_updated=bad)).reasons == [
            ss.INVALID_TIMESTAMP
        ]
    for bad in ("2027-02-30", "2027/02/03", "27-02-03", "2027-02-03T00:00:00Z"):
        assert one_row("employees", emp(joining_date=bad)).reasons == [ss.INVALID_DATE]


def test_invalid_calendar_date_rejects_the_record() -> None:
    row = one_row("records", rec(retention_end_date="2027-02-30"))
    assert row.reasons == [ss.INVALID_DATE]
    assert row.values["retention_end_date"] is None


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (True, True),
        (False, False),
        (" YES ", True),
        ("no", False),
        ("True", True),
        ("FALSE", False),
        ("1", True),
        ("0", False),
    ],
)
def test_legal_hold_booleans(raw: Any, expected: bool) -> None:
    row = one_row("records", rec(legal_hold=raw))
    assert row.reasons == [] and row.values["legal_hold"] is expected


def test_numeric_legal_hold_in_json_is_accepted() -> None:
    rows = ss.synthetic_bronze_rows("records", [rec(_json={"legal_hold": 1})])
    assert rows[0]["legal_hold"] == "1"
    assert ss.prepare_row("records", rows[0]).values["legal_hold"] is True


@pytest.mark.parametrize("raw", ["maybe", "Y", "2", "t"])
def test_unknown_booleans_are_rejected(raw: str) -> None:
    assert one_row("records", rec(legal_hold=raw)).reasons == [ss.INVALID_BOOLEAN]


def test_missing_boolean_is_a_missing_required_field() -> None:
    assert one_row("records", rec(legal_hold=None)).reasons == [
        ss.MISSING_REQUIRED_FIELD
    ]


def test_integers_convert_safely() -> None:
    assert one_row("records", rec(retention_years="007")).values["retention_years"] == 7
    for bad in ("seven", "5.0", "99999999999"):
        assert one_row("records", rec(retention_years=bad)).reasons == [
            ss.INVALID_INTEGER
        ]
    assert one_row("document_activities", act(version_number="x")).reasons == [
        ss.INVALID_INTEGER
    ]


def test_legitimate_optional_nulls_are_kept() -> None:
    employee = one_row("employees", emp(exit_date=""))
    assert employee.reasons == [] and employee.values["exit_date"] is None
    document = one_row("documents", doc(owner_id=None, expiry_date=None))
    assert document.reasons == []
    assert (
        document.values["owner_id"] is None and document.values["expiry_date"] is None
    )
    version = one_row("document_versions", ver("V1", change_description=None))
    assert version.reasons == []
    activity = one_row("document_activities", act(workflow_id=None))
    assert activity.reasons == [] and activity.values["workflow_id"] is None


def test_missing_mandatory_values_are_rejected() -> None:
    assert one_row("employees", emp("")).reasons == [ss.MISSING_PRIMARY_ID]
    assert one_row("employees", emp(joining_date="  ")).reasons == [
        ss.MISSING_REQUIRED_FIELD
    ]
    assert one_row("documents", doc(created_date=None)).reasons == [
        ss.MISSING_REQUIRED_FIELD
    ]


def test_range_and_cross_field_rules() -> None:
    assert one_row("documents", doc(current_version=0, file_size_kb=-1)).reasons == [
        ss.NEGATIVE_SIZE,
        ss.NONPOSITIVE_VERSION,
    ]
    assert one_row("documents", doc(file_size_kb=0)).reasons == []
    expired = one_row("documents", doc(expiry_date=date(2025, 12, 31)))
    assert expired.reasons == [ss.EXPIRY_BEFORE_CREATION]
    # Same UTC date as creation is allowed.
    assert one_row("documents", doc(expiry_date=date(2026, 1, 1))).reasons == []
    assert one_row(
        "employees", emp(exit_date="2019-12-31", employment_status="RESIGNED")
    ).reasons == [ss.EXIT_BEFORE_JOINING]
    assert one_row("records", rec(retention_end_date="2025-12-31")).reasons == [
        ss.INVERTED_RETENTION_DATES
    ]
    assert one_row("records", rec(retention_years="0")).reasons == [
        ss.NONPOSITIVE_RETENTION
    ]
    assert one_row("document_versions", ver("V1", number=0)).reasons == [
        ss.NONPOSITIVE_VERSION
    ]
    assert one_row("document_versions", ver("V1", file_size_kb=-5)).reasons == [
        ss.NEGATIVE_SIZE
    ]


def test_nested_details_are_flattened() -> None:
    row = one_row(
        "document_activities",
        act(details={"previous_status": "pending ", "new_status": None, "extra": 1}),
    )
    assert row.values["previous_status"] == "PENDING"
    assert row.values["new_status"] is None and row.values["comments"] is None
    empty = one_row("document_activities", act(details=None))
    assert empty.reasons == [] and empty.values["previous_status"] is None
    for bad in ("not json", "[1, 2]", "5"):
        assert one_row("document_activities", act(details=bad)).reasons == [
            ss.INVALID_DETAILS
        ]


# --- Quarantine --------------------------------------------------------------------


def test_rejected_rows_keep_a_lossless_payload_and_one_row_each() -> None:
    inputs = batch(
        employees=[emp("E9", joining_date="2021-02-29", last_updated="bad")],
        records=[rec("R1", retention_end_date="2027-02-30")],
        documents=[doc("DOC9", current_version=-1, file_size_kb=-1)],
    )
    result = run(inputs, datasets=("employees", "documents", "records"))
    assert len(result.quarantine) == 3
    by_dataset = {q["dataset"]: q for q in result.quarantine}

    employee = by_dataset["employees"]
    assert employee["reason_codes"] == [ss.INVALID_DATE, ss.INVALID_TIMESTAMP]
    assert employee["payload_format"] == "CSV_FIELDS_JSON"
    raw = {n: inputs["employees"][0][n] for n in bs.DATASETS["employees"].fields}
    assert json.loads(employee["original_payload"]) == raw
    assert (employee["run_id"], employee["batch_id"]) == (RUN_A, "b1")
    assert (employee["source_system"], employee["source_file"]) == (
        "EMS",
        "employees.csv",
    )
    assert employee["source_row_position"] == 1
    assert (employee["key_field"], employee["business_key"]) == ("employee_id", "E9")
    assert employee["quarantined_utc"] == RUN_UTC

    record = by_dataset["records"]
    assert record["payload_format"] == "JSONL_LINE"
    assert record["original_payload"] == inputs["records"][0]["_raw_payload"]

    document = by_dataset["documents"]
    assert document["payload_format"] == "PARQUET_ROW_JSON"
    payload = json.loads(document["original_payload"])
    assert payload["created_date"] == "2026-01-01T00:00:00.000000Z"
    assert payload["expiry_date"] is None and payload["file_size_kb"] == -1
    assert result.accounting["employees"].rejected == 1


def test_missing_business_id_is_quarantined_by_position() -> None:
    result = run(batch(employees=[emp("E1"), emp(" ")]), datasets=("employees",))
    (row,) = result.quarantine
    assert row["business_key"] is None and row["source_row_position"] == 2


# --- Duplicates and current rows ---------------------------------------------------


def test_exact_duplicates_collapse_to_the_first_position() -> None:
    result = run(batch(employees=[emp("E1"), emp("E2"), emp("E1")]))
    counts = result.accounting["employees"]
    assert (counts.received, counts.accepted, counts.duplicate) == (3, 2, 1)
    assert by_key(result, "employees")["E1"]["source_row_position"] == 1


def test_duplicates_compare_business_values_not_ingestion_metadata() -> None:
    rows = ss.synthetic_bronze_rows("employees", [emp("E1"), emp(" E1 ")])
    rows[1][bs.INGESTION_TIMESTAMP_COLUMN] = LOADED_AT
    result = run({"employees": rows})
    assert result.accounting["employees"].duplicate == 1


def test_latest_update_time_wins_and_older_rows_are_superseded() -> None:
    result = run(
        batch(
            employees=[
                emp("E1", last_updated=T1, location="Old"),
                emp("E1", last_updated=T2, location="New"),
            ]
        )
    )
    assert by_key(result, "employees")["E1"]["location"] == "New"
    counts = result.accounting["employees"]
    assert (counts.accepted, counts.superseded) == (1, 1)


def test_conflicting_ties_are_quarantined_without_a_winner() -> None:
    result = run(
        batch(
            employees=[
                emp("E1", location="A"),
                emp("E1", location="B"),
                emp("E1", location="A"),  # duplicate of the first
                emp("E1", last_updated="2025-01-01T00:00:00Z"),  # older
            ]
        )
    )
    assert result.tables["employees"] == []
    counts = result.accounting["employees"]
    assert (counts.rejected, counts.duplicate, counts.superseded) == (2, 1, 1)
    assert reasons(result, "employees") == {"E1": [ss.CONFLICTING_TIE]}


def test_invalid_latest_row_leaves_the_latest_valid_row_current() -> None:
    result = run(
        batch(
            employees=[
                emp("E1", last_updated=T1, location="Valid"),
                emp("E1", last_updated=T2, joining_date="2020-02-30"),
            ]
        )
    )
    assert by_key(result, "employees")["E1"]["location"] == "Valid"
    counts = result.accounting["employees"]
    assert (counts.accepted, counts.rejected) == (1, 1)


def test_newer_existing_state_supersedes_an_older_delivery() -> None:
    newer = run(batch("b2", employees=[emp("E1", last_updated=T2, location="New")]))
    older = run(batch("b1", employees=[emp("E1", location="Old")]), newer, run_id=RUN_B)
    assert by_key(older, "employees")["E1"]["location"] == "New"
    assert by_key(older, "employees")["E1"]["batch_id"] == "b2"
    assert older.accounting["employees"].superseded == 1


def test_newer_delivery_updates_the_current_row_and_lineage() -> None:
    first = run(batch("b1", employees=[emp("E1", location="Old")]))
    second = run(
        batch("b2", employees=[emp("E1", last_updated=T2, location="New")]),
        first,
        run_id=RUN_B,
    )
    row = by_key(second, "employees")["E1"]
    assert (row["location"], row["batch_id"], row["silver_run_id"]) == (
        "New",
        "b2",
        RUN_B,
    )
    assert second.accounting["employees"].updated == 1


def test_same_time_with_other_values_across_deliveries_is_a_tie() -> None:
    first = run(batch("b1", employees=[emp("E1", location="A")]))
    second = run(batch("b2", employees=[emp("E1", location="B")]), first, run_id=RUN_B)
    assert by_key(second, "employees")["E1"]["location"] == "A"
    assert reasons(second, "employees") == {"E1": [ss.CONFLICTING_TIE]}


def test_rows_of_earlier_deliveries_are_kept_when_absent_later() -> None:
    first = run(batch("b1", employees=[emp("E1"), emp("E2")]))
    second = run(batch("b2", employees=[emp("E1")]), first, run_id=RUN_B)
    assert set(by_key(second, "employees")) == {"E1", "E2"}


def test_distinct_events_and_workflow_attempts_are_preserved() -> None:
    inputs = base(
        document_versions=[ver("V1")],
        document_activities=[
            act("A1", workflow_id="WF1"),
            act("A2", workflow_id="WF2"),  # resubmission: a separate attempt
            act("A1", workflow_id="WF1"),  # exact duplicate
            act("A3", activity_type="APPROVED"),
            act("A3", activity_type="REJECTED"),  # same ID, other event
        ],
    )
    result = run(inputs)
    activities = by_key(result, "document_activities")
    assert set(activities) == {"A1", "A2"}
    assert {row["workflow_id"] for row in activities.values()} == {"WF1", "WF2"}
    counts = result.accounting["document_activities"]
    assert (counts.accepted, counts.duplicate, counts.rejected) == (2, 1, 2)
    assert reasons(result, "document_activities") == {"A3": [ss.CONFLICTING_TIE]}


# --- Ownership ---------------------------------------------------------------------


def test_owner_flags_follow_section_18() -> None:
    inputs = batch(
        departments=[dep()],
        employees=[
            emp("E1"),
            emp("E2", employment_status="RESIGNED", exit_date="2026-06-30"),
            emp("E3", employment_status="TERMINATED", exit_date="2026-06-30"),
        ],
        documents=[
            doc("DOC1", owner_id="E1"),
            doc("DOC2", owner_id="E2"),
            doc("DOC3", owner_id="E3"),
            doc("DOC4", owner_id=None),
            doc("DOC5", owner_id="E404"),
        ],
    )
    result = run(inputs)
    flags = {k: v["owner_flag"] for k, v in by_key(result, "documents").items()}
    assert flags == {
        "DOC1": ss.VALID,
        "DOC2": ss.INACTIVE_OWNER,
        "DOC3": ss.INACTIVE_OWNER,
        "DOC4": ss.MISSING_OWNER,
        "DOC5": ss.INVALID_OWNER,
    }
    counts = result.accounting["documents"]
    # Ownership exceptions stay accepted; they are warnings, not rejections.
    assert (counts.accepted, counts.rejected, counts.warning_rows) == (5, 0, 4)
    assert result.quarantine == []


def test_quarantined_employee_is_not_a_known_owner() -> None:
    inputs = batch(
        departments=[dep()],
        employees=[emp("E1", joining_date="bad")],
        documents=[doc("DOC1", owner_id="E1")],
    )
    assert by_key(run(inputs), "documents")["DOC1"]["owner_flag"] == ss.INVALID_OWNER


def test_employee_status_change_reevaluates_an_unchanged_document() -> None:
    first = run(base())
    assert by_key(first, "documents")["DOC1"]["owner_flag"] == ss.VALID
    resigned = emp(
        "E1", employment_status="RESIGNED", exit_date="2026-01-20", last_updated=T2
    )
    second = run(
        batch("b2", departments=[dep()], employees=[resigned], documents=[doc()]),
        first,
        run_id=RUN_B,
    )
    document = by_key(second, "documents")["DOC1"]
    assert document["owner_flag"] == ss.INACTIVE_OWNER
    assert document["batch_id"] == "b1"  # the document row itself did not change
    assert document["silver_run_id"] == RUN_B
    counts = second.accounting["documents"]
    assert (counts.accepted, counts.updated, counts.inserted) == (1, 1, 0)


def test_reference_warnings_on_departments_and_employees() -> None:
    inputs = batch(
        departments=[
            dep("D1", department_head_id="E1"),
            dep("D2", department_head_id="E9"),
        ],
        employees=[emp("E1"), emp("E2", department_id="D404")],
        documents=[doc(department_id="D404")],
    )
    result = run(inputs)
    assert by_key(result, "departments")["D1"]["warning_codes"] == []
    assert by_key(result, "departments")["D2"]["warning_codes"] == [
        ss.UNKNOWN_DEPARTMENT_HEAD
    ]
    assert by_key(result, "employees")["E2"]["warning_codes"] == [ss.UNKNOWN_DEPARTMENT]
    assert by_key(result, "documents")["DOC1"]["warning_codes"] == [
        ss.UNKNOWN_DEPARTMENT
    ]


# --- Versions and records ----------------------------------------------------------


def test_version_history_gaps_and_latest_version() -> None:
    inputs = base(
        document_versions=[
            ver("V1", "DOC1", 1),
            ver("V3", "DOC1", 3),
            ver("V4", "DOC1", 4),
            ver("V9", "DOC404", 1, modified_by="E404"),
        ]
    )
    inputs["documents"] = ss.synthetic_bronze_rows(
        "documents", [doc(current_version=4)], "b1"
    )
    result = run(inputs)
    versions = by_key(result, "document_versions")
    assert set(versions) == {"V1", "V3", "V4", "V9"}  # nothing manufactured
    assert [versions[v]["is_latest_version"] for v in ("V1", "V3", "V4")] == [
        False,
        False,
        True,
    ]
    assert versions["V3"]["warning_codes"] == [ss.VERSION_GAP]
    assert versions["V4"]["warning_codes"] == []
    assert versions["V9"]["warning_codes"] == [
        ss.MISSING_PARENT_DOCUMENT,
        ss.UNKNOWN_MODIFIER,
    ]
    assert by_key(result, "documents")["DOC1"]["current_version"] == 4


def test_a_missing_first_version_is_a_gap() -> None:
    result = run(base(document_versions=[ver("V2", "DOC1", 2)]))
    assert by_key(result, "document_versions")["V2"]["warning_codes"] == [
        ss.VERSION_GAP
    ]


def test_version_ids_and_document_version_pairs_are_unique() -> None:
    inputs = base(
        document_versions=[
            ver("V1", "DOC1", 1),
            ver("V2", "DOC1", 1),  # second row for DOC1 version 1
            ver("V3", "DOC1", 2),
            ver("V3", "DOC1", 2, file_size_kb=11),  # same ID, other values
        ]
    )
    result = run(inputs)
    assert result.tables["document_versions"] == []
    assert reasons(result, "document_versions") == {
        "V1": [ss.DUPLICATE_VERSION_NUMBER],
        "V2": [ss.DUPLICATE_VERSION_NUMBER],
        "V3": [ss.CONFLICTING_TIE],
    }


def test_test_extract_versions_are_rejected(small_dir: Path) -> None:
    """VER0002501 (version 0) and VER0002502 (negative size): test extracts only."""
    path = small_dir / "test_extracts" / "dms" / "document_versions.jsonl"
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    for row in rows:
        row["modified_date"] = ts(row["modified_date"])
    result = run(base(document_versions=rows))
    assert reasons(result, "document_versions") == {
        "VER0002501": [ss.NONPOSITIVE_VERSION],
        "VER0002502": [ss.NEGATIVE_SIZE],
    }


def test_one_registration_per_document_and_orphans_are_kept() -> None:
    inputs = base(
        records=[
            rec("R1", "DOC1"),
            rec("R2", "DOC1"),
            rec("R3", "DOC404", archive_status="ARCHIVED"),
        ]
    )
    result = run(inputs)
    assert set(by_key(result, "records")) == {"R3"}
    assert reasons(result, "records") == {
        "R1": [ss.DUPLICATE_DOCUMENT_REGISTRATION],
        "R2": [ss.DUPLICATE_DOCUMENT_REGISTRATION],
    }


def test_registration_of_a_document_already_registered_is_rejected() -> None:
    first = run(base(records=[rec("R1", "DOC1")]))
    second = run(base(records=[rec("R2", "DOC1")]), first, run_id=RUN_B)
    assert set(by_key(second, "records")) == {"R1"}
    assert reasons(second, "records") == {"R2": [ss.DUPLICATE_DOCUMENT_REGISTRATION]}


def test_activity_references_are_flagged_not_rejected() -> None:
    inputs = base(
        document_versions=[ver("V1")],
        document_activities=[
            act("A1"),
            act("A2", version_number=2),
            act("A3", document_id="DOC404", performed_by="E404"),
        ],
    )
    activities = by_key(run(inputs), "document_activities")
    assert activities["A1"]["warning_codes"] == []
    assert activities["A2"]["warning_codes"] == [ss.UNKNOWN_VERSION]
    assert activities["A3"]["warning_codes"] == [
        ss.UNKNOWN_ACTOR,
        ss.UNKNOWN_DOCUMENT,
        ss.UNKNOWN_VERSION,
    ]


# --- Accounting and replay ---------------------------------------------------------


def test_balance_problems_detect_unexplained_rows() -> None:
    good = ss.Accounting(
        "x", received=5, accepted=2, duplicate=1, superseded=1, rejected=1
    )
    assert ss.balance_problems(good) == []
    bad = ss.Accounting("x", received=5, accepted=2)
    assert "received 5" in ss.balance_problems(bad)[0]


def test_every_probe_row_lands_in_exactly_one_category() -> None:
    result = run(ss.PROBE_INPUTS, datasets=ALL)
    for dataset in ALL:
        counts = result.accounting[dataset]
        assert ss.balance_problems(counts) == []
        assert counts.received == len(ss.PROBE_INPUTS[dataset])
        rejected_positions = [
            q["source_row_position"]
            for q in result.quarantine
            if q["dataset"] == dataset
        ]
        assert (
            len(rejected_positions) == len(set(rejected_positions)) == counts.rejected
        )


def test_probe_batch_exercises_each_rule() -> None:
    """The Databricks parity check is only as good as the probe's coverage."""
    result = run(ss.PROBE_INPUTS, datasets=ALL)
    codes = Counter(code for q in result.quarantine for code in q["reason_codes"])
    rejected = {
        ss.MISSING_PRIMARY_ID, ss.INVALID_DATE, ss.INVALID_TIMESTAMP,
        ss.INVALID_INTEGER, ss.INVALID_BOOLEAN, ss.INVALID_STATUS,
        ss.INVALID_DETAILS, ss.NONPOSITIVE_VERSION, ss.NONPOSITIVE_RETENTION,
        ss.NEGATIVE_SIZE, ss.EXIT_BEFORE_JOINING, ss.EXPIRY_BEFORE_CREATION,
        ss.INVERTED_RETENTION_DATES, ss.CONFLICTING_TIE,
        ss.DUPLICATE_VERSION_NUMBER, ss.DUPLICATE_DOCUMENT_REGISTRATION,
    }  # fmt: skip
    assert rejected <= set(codes)
    warnings = {
        c for rows in result.tables.values() for r in rows for c in r["warning_codes"]
    }
    assert warnings == {
        ss.UNKNOWN_DEPARTMENT, ss.UNKNOWN_DEPARTMENT_HEAD,
        ss.MISSING_PARENT_DOCUMENT, ss.VERSION_GAP, ss.UNKNOWN_MODIFIER,
        ss.UNKNOWN_DOCUMENT, ss.UNKNOWN_VERSION, ss.UNKNOWN_ACTOR,
    }  # fmt: skip
    flags = {row["owner_flag"] for row in result.tables["documents"]}
    assert flags == {ss.VALID, ss.INACTIVE_OWNER, ss.MISSING_OWNER, ss.INVALID_OWNER}
    totals = Counter()
    for counts in result.accounting.values():
        totals.update(duplicate=counts.duplicate, superseded=counts.superseded)
    assert totals["duplicate"] and totals["superseded"]


def test_identical_replay_reaches_the_same_state() -> None:
    first = run(ss.PROBE_INPUTS, datasets=ALL)
    replay = run(ss.PROBE_INPUTS, first, datasets=ALL, run_id=RUN_B)
    assert replay.tables == first.tables  # silver_run_id stays RUN_A as well
    assert replay.quarantine == first.quarantine
    for dataset in ALL:
        a, b = first.accounting[dataset], replay.accounting[dataset]
        assert (b.inserted, b.updated, b.quarantine_inserted) == (0, 0, 0)
        assert b.unchanged == len(first.tables[dataset])
        # The same rows are accepted, duplicate, superseded and rejected.
        assert (a.received, a.accepted, a.duplicate, a.superseded, a.rejected) == (
            b.received, b.accepted, b.duplicate, b.superseded, b.rejected,
        )  # fmt: skip


def test_check_state_refuses_duplicate_keys() -> None:
    row = {"employee_id": "E1"}
    with pytest.raises(ss.SilverError, match="duplicate keys"):
        ss.check_state({"employees": [row, dict(row)]})


def test_compare_results_reports_differences() -> None:
    expected = run(ss.PROBE_INPUTS, datasets=ALL)
    tables = {
        d: [{c: ss.jsonable(v) for c, v in row.items()} for row in rows]
        for d, rows in expected.tables.items()
    }
    quarantine = [
        {c: ss.jsonable(v) for c, v in q.items()} for q in expected.quarantine
    ]
    accounting = {d: a.as_row() for d, a in expected.accounting.items()}
    assert ss.compare_results(expected, tables, quarantine, accounting) == []
    tables["documents"][0]["owner_flag"] = "SOMETHING_ELSE"
    accounting["records"]["rejected"] += 1
    problems = ss.compare_results(expected, tables, quarantine[1:], accounting)
    assert len(problems) == 3


# --- Fixture expectations through the real chain ------------------------------------


@pytest.fixture(scope="module")
def demo_batch(demo_dir: Path, tmp_path_factory: pytest.TempPathFactory) -> Path:
    return extract_batch(
        ExtractionRequest(
            profile="demo",
            output_dir=tmp_path_factory.mktemp("silver-demo"),
            source_dir=demo_dir.parent,
            batch_id="demo-batch",
        ),
        mysql_settings=SETTINGS,
        mysql_connect=FakeConnector(tables_from_fixture(demo_dir / "clean")),
        clock=lambda: AS_OF,
    ).batch_dir


@pytest.fixture(scope="module")
def full_batch(small_dir: Path, tmp_path_factory: pytest.TempPathFactory) -> Path:
    records = small_dir / "faulty" / "rms" / "records.jsonl"
    with api_client(records, "small", "faulty") as client:
        return extract_batch(
            ExtractionRequest(
                profile="small",
                variant="faulty",
                output_dir=tmp_path_factory.mktemp("silver-full"),
                source_dir=small_dir.parent,
                batch_id="full-batch",
            ),
            mysql_settings=SMALL_SETTINGS,
            mysql_connect=FakeConnector(tables_from_fixture(small_dir / "faulty")),
            records_client=client,
            clock=lambda: AS_OF,
        ).batch_dir


def bronze_inputs(batch_dir: Path, datasets: tuple[str, ...]) -> dict:
    """Bronze rows exactly as 01_bronze stores them (T6 reader and positions)."""
    inputs = {}
    for dataset in datasets:
        names = [n for n, _ in bs.bronze_columns(dataset)]
        path = batch_dir / bs.DATASETS[dataset].file_name
        inputs[dataset] = [
            dict(zip(names, row, strict=True))
            for row in bs.bronze_rows(path, dataset, batch_dir.name, LOADED_AT)
        ]
    return inputs


@pytest.fixture(scope="module")
def demo_result(demo_batch: Path) -> ss.SilverResult:
    return run(bronze_inputs(demo_batch, DEMO), datasets=DEMO)


@pytest.fixture(scope="module")
def full_result(full_batch: Path) -> ss.SilverResult:
    return run(bronze_inputs(full_batch, ALL), datasets=ALL)


def active_exceptions(result: ss.SilverResult) -> Counter:
    return Counter(
        (row["department_id"], row["owner_flag"])
        for row in result.tables["documents"]
        if row["document_status"] == "ACTIVE" and row["owner_flag"] != ss.VALID
    )


def test_demo_fixture_matches_section_9(
    demo_result: ss.SilverResult, demo_dir: Path
) -> None:
    expected = json.loads(
        (demo_dir / "expected" / "demo_expected_results.json").read_text("utf-8")
    )
    flags = {k: v["owner_flag"] for k, v in by_key(demo_result, "documents").items()}
    assert flags == {
        d["document_id"]: d["expected_owner_flag"] for d in expected["documents"]
    }
    assert len(flags) == expected["silver_documents"] == 4
    assert active_exceptions(demo_result) == {
        (e["department_id"], e["owner_flag"]): e["affected_documents"]
        for e in expected["active_ownership_exceptions"]
    }
    assert demo_result.quarantine == []
    assert set(demo_result.tables) == set(DEMO)  # versions, RMS and WMS untouched


def test_demo_replay_keeps_four_documents_and_two_exceptions(
    demo_batch: Path, demo_result: ss.SilverResult
) -> None:
    replay = run(
        bronze_inputs(demo_batch, DEMO), demo_result, datasets=DEMO, run_id=RUN_B
    )
    assert len(replay.tables["documents"]) == 4
    assert sum(active_exceptions(replay).values()) == 2
    assert replay.tables == demo_result.tables
    assert all(a.inserted == a.updated == 0 for a in replay.accounting.values())


def test_full_faulty_fixture_counts_balance(full_result: ss.SilverResult) -> None:
    counts = {d: full_result.accounting[d] for d in ALL}
    for c in counts.values():
        assert ss.balance_problems(c) == []
    summary = {
        d: (c.received, c.accepted, c.duplicate, c.superseded, c.rejected)
        for d, c in counts.items()
    }
    # Derived from the generation contract (section 3 volumes) and the fault
    # manifest: one duplicated event, one impossible retention date.
    assert summary == {
        "departments": (10, 10, 0, 0, 0),
        "employees": (100, 100, 0, 0, 0),
        "documents": (1000, 1000, 0, 0, 0),
        "document_versions": (2499, 2499, 0, 0, 0),
        "records": (1000, 999, 0, 0, 1),
        "document_activities": (5001, 5000, 1, 0, 0),
    }
    assert sum(len(rows) for rows in full_result.tables.values()) == 9608


def test_full_faulty_fixture_matches_the_fault_manifest(
    full_result: ss.SilverResult, small_expected_errors: dict[str, Any]
) -> None:
    faults = {
        f["expected_rule"]: f
        for f in small_expected_errors["faults"]
        if f["variant"] == "faulty"
    }
    documents = by_key(full_result, "documents")
    assert documents[faults["INACTIVE_OWNER"]["document_id"]]["owner_flag"] == (
        ss.INACTIVE_OWNER
    )
    assert documents[faults["MISSING_OWNER"]["document_id"]]["owner_flag"] == (
        ss.MISSING_OWNER
    )
    non_valid = {k for k, v in documents.items() if v["owner_flag"] != ss.VALID}
    assert non_valid == {"DOC000005", "DOC000006"}

    (quarantined,) = full_result.quarantine
    assert quarantined["business_key"] == faults["INVALID_DATE"]["affected_id"]
    assert quarantined["reason_codes"] == [ss.INVALID_DATE]
    assert '"retention_end_date":"2027-02-30"' in quarantined["original_payload"]

    duplicate = faults["DUPLICATE_EVENT"]["affected_id"]
    outcomes = [
        o.category
        for o in full_result.outcomes["document_activities"]
        if o.prepared.values["activity_id"] == duplicate
    ]
    assert outcomes == [ss.ACCEPTED, ss.DUPLICATE]
    assert duplicate in by_key(full_result, "document_activities")

    gap_document = faults["VERSION_GAP"]["document_id"]
    versions = sorted(
        (v["version_number"], v["is_latest_version"], v["warning_codes"])
        for v in full_result.tables["document_versions"]
        if v["document_id"] == gap_document
    )
    assert versions == [(1, False, []), (3, False, [ss.VERSION_GAP]), (4, True, [])]
    gaps = [v for v in full_result.tables["document_versions"] if v["warning_codes"]]
    assert len(gaps) == 1
    latest = sum(
        v["is_latest_version"] for v in full_result.tables["document_versions"]
    )
    assert latest == 1000
    assert documents[gap_document]["current_version"] == 4

    # Reconciliation cases stay available for T9, with both source values.
    records = by_key(full_result, "records")
    by_document = {r["document_id"]: r for r in records.values()}
    assert faults["MISSING_RMS"]["document_id"] not in by_document
    orphan = faults["MISSING_DMS"]
    assert records[orphan["affected_id"]]["document_id"] == orphan["document_id"]
    assert orphan["document_id"] not in documents
    conflict = faults["ARCHIVE_CONFLICT"]["document_id"]
    assert by_document[conflict]["archive_status"] == "ARCHIVED"
    assert documents[conflict]["document_status"] == "ACTIVE"


def test_full_faulty_replay_is_idempotent(
    full_batch: Path, full_result: ss.SilverResult
) -> None:
    replay = run(
        bronze_inputs(full_batch, ALL), full_result, datasets=ALL, run_id=RUN_C
    )
    assert replay.tables == full_result.tables
    assert replay.quarantine == full_result.quarantine
    for dataset in ALL:
        counts = replay.accounting[dataset]
        assert (counts.inserted, counts.updated, counts.quarantine_inserted) == (
            0,
            0,
            0,
        )


# --- Preflight and isolation --------------------------------------------------------


class FakeStore:
    """In-memory facts with the SilverStore interface."""

    def __init__(self, deliveries, stats=None, tables=None, runs=None) -> None:
        self.deliveries = deliveries
        self.stats = stats or {}
        self.tables = tables or {}
        self.runs = runs or []

    def table_problems(self, name: str, expected) -> list[str]:
        if name not in self.tables:
            return [ss.MISSING_TABLE]
        return bs.column_problems(self.tables[name], expected)

    def saved_deliveries(self, batch_id: str) -> list[dict[str, Any]]:
        return [d for d in self.deliveries if d["batch_id"] == batch_id]

    def bronze_stats(self, dataset: str, batch_id: str, source_file: str):
        return self.stats.get((dataset, batch_id, source_file), bs.RowStats())

    def run_events(self) -> list[dict[str, Any]]:
        return self.runs


def delivery(dataset: str, status: str, rows: int, **kw: Any) -> dict[str, Any]:
    event = {
        "batch_id": "demo-live-001",
        "dataset": dataset,
        "source_system": bs.DATASETS[dataset].source_system,
        "source_file": bs.DATASETS[dataset].file_name,
        "extraction_run_id": "f" * 32,
        "profile": "demo",
        "mode": "demo",
        "variant": "clean",
        "as_of_utc": "2027-01-01T10:15:00Z",
        "file_bytes": 100,
        "file_sha256": "0" * 64,
        "manifest_row_count": rows,
        "status": status,
        "loaded_row_count": rows if status == bs.COMPLETED else None,
        "bronze_attempt_id": "e" * 32,
        "event_utc": LOADED_AT,
    }
    event.update(kw)
    return event


DEMO_ROWS = {"departments": 2, "employees": 3, "documents": 4}


def demo_store(**changes: Any) -> FakeStore:
    params, _ = ss.parse_parameters(raw_params(), lambda: RUN_A)
    assert params is not None
    deliveries = [
        event
        for dataset, rows in DEMO_ROWS.items()
        for event in (
            delivery(dataset, bs.STARTED, rows),
            delivery(dataset, bs.COMPLETED, rows),
        )
    ]
    stats = {
        (d, "demo-live-001", bs.DATASETS[d].file_name): bs.RowStats(n, n, 1, n)
        for d, n in DEMO_ROWS.items()
    }
    tables = {params.bronze_table(d): bs.bronze_columns(d) for d in DEMO}
    tables[params.delivery_table] = list(bs.DELIVERY_COLUMNS)
    values = {"deliveries": deliveries, "stats": stats, "tables": tables}
    values.update(changes)
    return FakeStore(**values)


def preflight(store: FakeStore, zone: str = "UTC", **raw: str):
    return ss.run_preflight(
        raw_params(**raw),
        spark_available=True,
        session_time_zone=zone,
        new_run_id=lambda: RUN_A,
        namespace_checks=lambda params: [bs.Check("catalog.access", ss.PASS)],
        store_factory=lambda params: store,
    )


def statuses(report: ss.SilverPreflight, name: str) -> dict[str, str]:
    return {c.dataset: c.status for c in report.checks if c.name == name}


def test_demo_preflight_passes_and_skips_full_only_datasets() -> None:
    params, report = preflight(demo_store())
    assert report.ok, report.failures()
    assert params is not None and params.datasets == DEMO
    assert report.counts == DEMO_ROWS
    assert report.batch["variant"] == "clean"
    assert statuses(report, "bronze.delivery") == {
        "document_versions": ss.SKIPPED,
        "records": ss.SKIPPED,
        "document_activities": ss.SKIPPED,
    }
    assert set(report.new_tables) == {*DEMO, ss.QUARANTINE_TABLE, ss.RUN_TABLE}


def test_preflight_requires_utc_session_time_zone() -> None:
    _, report = preflight(demo_store(), zone="Asia/Kolkata")
    assert statuses(report, "spark.time_zone") == {"-": ss.FAIL}


def test_incomplete_delivery_is_refused() -> None:
    store = demo_store()
    store.deliveries = [
        d
        for d in store.deliveries
        if not (d["dataset"] == "documents" and d["status"] == bs.COMPLETED)
    ]
    _, report = preflight(store)
    (failure,) = report.failures()
    assert failure.dataset == "documents" and "never completed" in failure.detail


def test_bronze_rows_must_match_the_completed_count() -> None:
    store = demo_store()
    store.stats[("employees", "demo-live-001", "employees.csv")] = bs.RowStats(
        4, 4, 1, 4
    )
    _, report = preflight(store)
    (failure,) = report.failures()
    assert failure.name == "bronze.rows" and "manifest says 3" in failure.detail


def test_missing_batch_and_profile_mismatch_are_refused() -> None:
    _, report = preflight(demo_store(deliveries=[]))
    assert "run 01_bronze first" in report.failures()[0].detail
    store = demo_store()
    _, report = preflight(store, profile="small")
    assert "run 01_bronze" in report.failures()[0].detail  # no full Bronze tables
    small, _ = ss.parse_parameters(raw_params(profile="small"), lambda: RUN_A)
    assert small is not None
    for dataset in ALL:
        store.tables[small.bronze_table(dataset)] = bs.bronze_columns(dataset)
    _, report = preflight(store, profile="small")
    assert "profile demo" in report.failures()[0].detail


def test_mixed_or_out_of_mode_deliveries_are_refused() -> None:
    store = demo_store()
    store.deliveries[0] = {**store.deliveries[0], "variant": "faulty"}
    _, report = preflight(store)
    assert "mixed variant" in report.failures()[0].detail
    store = demo_store()
    store.deliveries.append(delivery("records", bs.COMPLETED, 1))
    _, report = preflight(store)
    assert report.failures()[0].dataset == "records"


def test_full_mode_requires_all_six_deliveries() -> None:
    store = demo_store()
    store.deliveries = [
        {**d, "profile": "small", "mode": "full", "variant": "faulty"}
        for d in store.deliveries
    ]
    params, _ = ss.parse_parameters(raw_params(profile="small"), lambda: RUN_A)
    assert params is not None
    for d in ALL:
        store.tables[params.bronze_table(d)] = bs.bronze_columns(d)
    _, report = preflight(store, profile="small")
    missing = {c.dataset for c in report.failures()}
    assert missing == {"document_versions", "records", "document_activities"}


def test_incompatible_bronze_or_silver_tables_are_refused() -> None:
    params, _ = ss.parse_parameters(raw_params(), lambda: RUN_A)
    assert params is not None
    store = demo_store()
    store.tables[params.bronze_table("documents")] = bs.bronze_columns("documents")[:-1]
    _, report = preflight(store)
    assert statuses(report, "bronze.table")["documents"] == ss.FAIL

    store = demo_store()
    store.tables[params.silver_table("documents")] = ss.silver_columns("employees")
    _, report = preflight(store)
    assert statuses(report, "silver.table")["documents"] == ss.FAIL
    store = demo_store()
    store.tables[params.silver_table("documents")] = ss.silver_columns("documents")
    _, report = preflight(store)
    assert report.ok and "documents" not in report.new_tables


def test_a_namespace_holds_one_scenario_only() -> None:
    other = [{"run_id": RUN_B, "profile": "small", "variant": "faulty"}]
    _, report = preflight(demo_store(runs=other))
    (failure,) = report.failures()
    assert failure.name == "silver.namespace" and "small" in failure.detail
    same = [{"run_id": RUN_B, "profile": "demo", "variant": "clean"}]
    _, report = preflight(demo_store(runs=same))
    assert report.ok


def test_a_run_id_is_never_reused() -> None:
    used = [{"run_id": RUN_A, "profile": "demo", "variant": "clean"}]
    _, report = preflight(demo_store(runs=used))
    assert statuses(report, "silver.run_id") == {"-": ss.FAIL}


def test_only_the_requested_batch_is_read() -> None:
    store = demo_store()
    store.deliveries += [
        delivery(d, bs.COMPLETED, 7, batch_id="other-batch", profile="small")
        for d in DEMO
    ]
    _, report = preflight(store)
    assert report.ok and report.counts == DEMO_ROWS


def test_demo_and_small_results_never_share_rows() -> None:
    """Each scenario is transformed from its own batch only, into its own state."""
    demo = run(base())
    small = run(batch("s1", departments=[dep("D1", location="Other")]))
    assert by_key(demo, "departments")["D1"]["location"] == "Pune"
    assert by_key(small, "departments")["D1"]["location"] == "Other"
    assert {r["batch_id"] for rows in demo.tables.values() for r in rows} == {"b1"}


def test_run_events_carry_accounting_and_scenario() -> None:
    params, _ = ss.parse_parameters(raw_params(), lambda: RUN_A)
    assert params is not None
    counts = ss.Accounting("documents", received=4, accepted=4, warning_rows=2)
    event = ss.run_event(
        params, {"profile": "demo", "variant": "clean", "mode": "demo"},
        "documents", ss.COMPLETED, RUN_UTC, counts,
    )  # fmt: skip
    assert list(event) == [name for name, _ in ss.RUN_COLUMNS]
    assert (event["received"], event["warning_rows"], event["rejected"]) == (4, 2, 0)
    assert event["silver_namespace"] == "workspace.silver."
    started = ss.run_event(
        params, {"profile": "demo", "variant": "clean", "mode": "demo"},
        ss.RUN_ALL, ss.STARTED, RUN_UTC,
    )  # fmt: skip
    assert started["received"] is None
