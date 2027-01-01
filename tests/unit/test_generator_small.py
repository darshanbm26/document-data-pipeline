"""The clean small profile: exact counts, keys, links, dates and serialization.

Every check reads the written files and recomputes the property here, so the
generator's own validator is not trusted to check itself.
"""

from __future__ import annotations

import json
import re
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from data_generator.dms import DOCUMENT_FIELDS, VERSION_FIELDS
from data_generator.ems import DEPARTMENT_FIELDS, EMPLOYEE_FIELDS
from data_generator.profiles import PROFILES
from data_generator.rms import RECORD_FIELDS
from data_generator.wms import ACTIVITY_FIELDS
from data_generator.writer import file_sha256

Data = dict[str, list[dict[str, Any]]]

TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$")
DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
REFERENCE = "2026-12-30T00:00:00.000000Z"
PRIMARY_KEYS = {
    "departments": "department_id",
    "employees": "employee_id",
    "documents": "document_id",
    "document_versions": "version_id",
    "records": "record_id",
    "document_activities": "activity_id",
}
ID_PATTERNS = {
    "departments": r"DEP\d{3}",
    "employees": r"EMP\d{5}",
    "documents": r"DOC\d{6}",
    "document_versions": r"VER\d{7}",
    "records": r"REC\d{6}",
    "document_activities": r"ACT\d{7}",
}


def active_employees(data: Data) -> set[str]:
    return {
        e["employee_id"]
        for e in data["employees"]
        if e["employment_status"] == "ACTIVE"
    }


@pytest.mark.parametrize("dataset", list(PRIMARY_KEYS))
def test_exact_clean_row_counts(small_clean: Data, dataset: str) -> None:
    assert len(small_clean[dataset]) == PROFILES["small"].counts[dataset]


@pytest.mark.parametrize("dataset", list(PRIMARY_KEYS))
def test_primary_identifiers_are_unique_zero_padded_strings(
    small_clean: Data, dataset: str
) -> None:
    keys = [row[PRIMARY_KEYS[dataset]] for row in small_clean[dataset]]
    assert len(keys) == len(set(keys))
    assert all(re.fullmatch(ID_PATTERNS[dataset], key) for key in keys)
    assert keys == sorted(keys)  # stable file order


def test_employees_reference_existing_departments(small_clean: Data) -> None:
    departments = {d["department_id"] for d in small_clean["departments"]}
    assert {e["department_id"] for e in small_clean["employees"]} <= departments


def test_department_heads_are_active_members_of_their_department(
    small_clean: Data,
) -> None:
    employees = {e["employee_id"]: e for e in small_clean["employees"]}
    for department in small_clean["departments"]:
        head = employees[department["department_head_id"]]
        assert head["department_id"] == department["department_id"]
        assert head["employment_status"] == "ACTIVE"


def test_employment_statuses_and_dates_are_consistent(small_clean: Data) -> None:
    statuses = {e["employment_status"] for e in small_clean["employees"]}
    assert statuses == {"ACTIVE", "RESIGNED", "TERMINATED"}
    for employee in small_clean["employees"]:
        assert DATE.match(employee["joining_date"])
        assert TIMESTAMP.match(employee["last_updated"])
        assert employee["last_updated"] < REFERENCE
        if employee["employment_status"] == "ACTIVE":
            assert employee["exit_date"] == ""
        else:
            assert employee["joining_date"] < employee["exit_date"] < "2026-12-30"


def test_document_owners_and_departments_are_valid(small_clean: Data) -> None:
    departments = {d["department_id"] for d in small_clean["departments"]}
    active = active_employees(small_clean)
    for document in small_clean["documents"]:
        assert document["department_id"] in departments
        # Clean fixture: every owner is an active employee.
        assert document["owner_id"] in active
        assert document["document_status"] in {
            "DRAFT",
            "PENDING",
            "ACTIVE",
            "EXPIRED",
            "ARCHIVED",
        }


def test_document_dates_are_valid(small_clean: Data) -> None:
    for document in small_clean["documents"]:
        assert TIMESTAMP.match(document["created_date"])
        assert document["created_date"] <= document["updated_date"] < REFERENCE
        expiry = document["expiry_date"]
        if expiry is not None:
            assert DATE.match(expiry)
            assert expiry > document["created_date"][:10]
        if document["document_status"] == "EXPIRED":
            assert expiry is not None and expiry < "2026-12-30"


def test_versions_have_parents_unique_pairs_and_no_gaps(small_clean: Data) -> None:
    documents = {d["document_id"]: d for d in small_clean["documents"]}
    by_document: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for version in small_clean["document_versions"]:
        assert version["document_id"] in documents
        by_document[version["document_id"]].append(version)
    pairs = [
        (v["document_id"], v["version_number"])
        for v in small_clean["document_versions"]
    ]
    assert len(pairs) == len(set(pairs))
    assert set(by_document) == set(documents)  # one initial version each
    for versions in by_document.values():
        numbers = [v["version_number"] for v in versions]
        assert numbers == list(range(1, len(versions) + 1))


def test_current_version_size_and_time_match_latest_version(small_clean: Data) -> None:
    latest: dict[str, dict[str, Any]] = {}
    for version in small_clean["document_versions"]:
        latest[version["document_id"]] = version
    for document in small_clean["documents"]:
        version = latest[document["document_id"]]
        assert document["current_version"] == version["version_number"]
        assert document["file_size_kb"] == version["file_size_kb"]
        assert document["updated_date"] >= version["modified_date"]


def test_version_history_is_chronological(small_clean: Data) -> None:
    documents = {d["document_id"]: d for d in small_clean["documents"]}
    active = active_employees(small_clean)
    previous: dict[str, str] = {}
    for version in small_clean["document_versions"]:
        document = documents[version["document_id"]]
        assert TIMESTAMP.match(version["modified_date"])
        assert version["file_size_kb"] >= 0
        assert version["version_number"] > 0
        assert version["modified_by"] in active
        if version["version_number"] == 1:
            assert version["modified_date"] == document["created_date"]
        else:
            assert version["modified_date"] > previous[version["document_id"]]
        previous[version["document_id"]] = version["modified_date"]


def test_records_register_each_document_once_with_consistent_dates(
    small_clean: Data,
) -> None:
    documents = {d["document_id"]: d for d in small_clean["documents"]}
    linked = [r["document_id"] for r in small_clean["records"]]
    assert sorted(linked) == sorted(documents)
    compatible = {
        "DRAFT": "ACTIVE",
        "PENDING": "ACTIVE",
        "ACTIVE": "ACTIVE",
        "EXPIRED": "ARCHIVED",
        "ARCHIVED": "ARCHIVED",
    }
    for record in small_clean["records"]:
        document = documents[record["document_id"]]
        assert isinstance(record["legal_hold"], bool)
        assert record["retention_years"] in {3, 5, 7, 10}
        assert record["classification"] in {
            "PUBLIC",
            "INTERNAL",
            "CONFIDENTIAL",
            "RESTRICTED",
        }
        start = date.fromisoformat(record["retention_start_date"])
        end = date.fromisoformat(record["retention_end_date"])
        assert start.isoformat() == document["created_date"][:10]
        assert end.year - start.year == record["retention_years"]
        assert record["archive_status"] == compatible[document["document_status"]]
        assert record["last_updated"] < REFERENCE


def test_activities_reference_valid_documents_versions_and_actors(
    small_clean: Data,
) -> None:
    versions = {
        (v["document_id"], v["version_number"])
        for v in small_clean["document_versions"]
    }
    documents = {d["document_id"]: d for d in small_clean["documents"]}
    active = active_employees(small_clean)
    for activity in small_clean["document_activities"]:
        assert (activity["document_id"], activity["version_number"]) in versions
        assert activity["performed_by"] in active
        assert TIMESTAMP.match(activity["activity_timestamp"])
        document = documents[activity["document_id"]]
        assert document["created_date"] <= activity["activity_timestamp"] < REFERENCE


def test_activities_are_chronological_and_workflows_are_logical(
    small_clean: Data,
) -> None:
    documents = {d["document_id"]: d for d in small_clean["documents"]}
    by_document: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for activity in small_clean["document_activities"]:
        by_document[activity["document_id"]].append(activity)
    workflow_owner: dict[str, str] = {}
    resubmissions = 0
    for document_id, activities in by_document.items():
        times = [a["activity_timestamp"] for a in activities]
        assert times == sorted(times)
        assert activities[0]["activity_type"] == "CREATED"
        attempts: dict[str, list[str]] = defaultdict(list)
        for activity in activities:
            workflow = activity["workflow_id"]
            if activity["activity_type"] in {"SUBMITTED", "APPROVED", "REJECTED"}:
                assert workflow is not None
                # A workflow ID belongs to exactly one document.
                assert workflow_owner.setdefault(workflow, document_id) == document_id
                attempts[workflow].append(activity["activity_type"])
            else:
                assert workflow is None
        sequences = list(attempts.values())
        for sequence in sequences:
            # Submission always comes first, then at most one decision.
            assert sequence in (
                ["SUBMITTED"],
                ["SUBMITTED", "APPROVED"],
                ["SUBMITTED", "REJECTED"],
            )
        if len(sequences) > 1:
            assert sequences[0] == ["SUBMITTED", "REJECTED"]
            resubmissions += 1  # a resubmission used a new workflow ID
        status = documents[document_id]["document_status"]
        if status in {"ACTIVE", "EXPIRED", "ARCHIVED"}:
            assert sequences[-1] == ["SUBMITTED", "APPROVED"]
        elif status == "PENDING":
            assert sequences[-1] == ["SUBMITTED"]
    assert resubmissions > 0


def test_nested_activity_details_are_preserved(small_clean: Data) -> None:
    for activity in small_clean["document_activities"]:
        assert list(activity) == list(ACTIVITY_FIELDS)
        assert set(activity["details"]) == {"previous_status", "new_status", "comments"}
    approved = next(
        a
        for a in small_clean["document_activities"]
        if a["activity_type"] == "APPROVED"
    )
    assert approved["details"]["previous_status"] == "PENDING"
    assert approved["details"]["new_status"] == "ACTIVE"


def test_csv_files_have_contract_headers_and_keep_leading_zeroes(
    small_dir: Path,
) -> None:
    for name, fields in (
        ("departments", DEPARTMENT_FIELDS),
        ("employees", EMPLOYEE_FIELDS),
    ):
        path = small_dir / "clean" / "ems" / f"{name}.csv"
        header = path.read_text(encoding="utf-8").splitlines()[0]
        assert header == ",".join(fields)
        frame = pd.read_csv(path, dtype=str, keep_default_na=False)
        assert frame.iloc[0, 0].endswith("001")
        assert "\r" not in path.read_text(encoding="utf-8")
    employees = pd.read_csv(small_dir / "clean" / "ems" / "employees.csv", dtype=str)
    assert employees["employee_id"].iloc[0] == "EMP00001"
    # Empty field is read as missing: null exit dates for active employees.
    active = employees[employees["employment_status"] == "ACTIVE"]
    assert active["exit_date"].isna().all()


@pytest.mark.parametrize(
    ("relative", "fields"),
    [
        ("dms/documents.jsonl", DOCUMENT_FIELDS),
        ("dms/document_versions.jsonl", VERSION_FIELDS),
        ("rms/records.jsonl", RECORD_FIELDS),
        ("wms/document_activities.jsonl", ACTIVITY_FIELDS),
    ],
)
def test_json_lines_are_compact_ordered_objects(
    small_dir: Path, relative: str, fields: tuple[str, ...]
) -> None:
    text = (small_dir / "clean" / relative).read_text(encoding="utf-8")
    assert text.endswith("\n") and "\r" not in text
    for line in text.splitlines():
        row = json.loads(line)
        assert list(row) == list(fields)
        assert line == json.dumps(row, ensure_ascii=False, separators=(",", ":"))


def test_json_nulls_are_null_not_empty_strings(small_clean: Data) -> None:
    descriptions = [v["change_description"] for v in small_clean["document_versions"]]
    assert None in descriptions and "" not in descriptions


def test_summary_records_row_counts_and_checksums(small_dir: Path) -> None:
    summary = json.loads((small_dir / "generation_summary.json").read_text("utf-8"))
    assert summary["profile"] == "small"
    assert summary["seed"] == 42
    assert summary["reference_date"] == "2026-12-30"
    for entry in summary["files"]:
        path = small_dir / entry["path"]
        assert file_sha256(path) == entry["sha256"]
        assert path.stat().st_size == entry["bytes"]
    rows = {e["path"]: e["rows"] for e in summary["files"]}
    assert rows["clean/wms/document_activities.jsonl"] == 5_000


def test_timestamps_parse_as_utc_before_reference(small_clean: Data) -> None:
    reference = datetime(2026, 12, 30)
    for document in small_clean["documents"]:
        created = datetime.strptime(document["created_date"], "%Y-%m-%dT%H:%M:%S.%fZ")
        assert created < reference
