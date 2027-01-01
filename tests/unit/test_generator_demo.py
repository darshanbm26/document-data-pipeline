"""The demo profile reproduces the first demo fixture of architecture section 9."""

from __future__ import annotations

import json
from collections import Counter
from datetime import date
from pathlib import Path

import pytest

from data_generator.generator import generate
from data_generator.profiles import DEFAULT_REFERENCE_DATE, PROFILES
from tests.unit.fixture_reader import read_variant


def test_demo_contains_only_the_three_demo_datasets(demo_dir: Path) -> None:
    files = sorted(p.relative_to(demo_dir).as_posix() for p in demo_dir.rglob("*.*"))
    assert files == [
        "clean/dms/documents.jsonl",
        "clean/ems/departments.csv",
        "clean/ems/employees.csv",
        "expected/demo_expected_results.json",
        "generation_summary.json",
    ]


def test_demo_departments_and_employees_match_section_9(demo_dir: Path) -> None:
    data = read_variant(demo_dir, "clean")
    departments = {d["department_id"]: d for d in data["departments"]}
    assert {k: v["department_name"] for k, v in departments.items()} == {
        "DEP001": "Underwriting",
        "DEP002": "HR",
    }
    employees = {
        e["employee_id"]: (e["department_id"], e["employment_status"], e["exit_date"])
        for e in data["employees"]
    }
    assert employees == {
        "EMP001": ("DEP001", "RESIGNED", "2026-12-20"),
        "EMP002": ("DEP001", "ACTIVE", ""),  # empty CSV field means null
        "EMP003": ("DEP002", "ACTIVE", ""),
    }
    # Heads are active employees of their own department.
    assert departments["DEP001"]["department_head_id"] == "EMP002"
    assert departments["DEP002"]["department_head_id"] == "EMP003"


def test_demo_documents_match_section_9(demo_dir: Path) -> None:
    documents = read_variant(demo_dir, "clean")["documents"]
    assert [
        (d["document_id"], d["department_id"], d["owner_id"], d["document_status"])
        for d in documents
    ] == [
        ("DOC001", "DEP001", "EMP001", "ACTIVE"),
        ("DOC002", "DEP001", "EMP002", "ACTIVE"),
        ("DOC003", "DEP002", None, "ACTIVE"),
        ("DOC004", "DEP002", "EMP003", "ARCHIVED"),
    ]
    for document in documents:
        assert document["current_version"] == 1
        assert document["created_date"] < "2026-12-20"  # ISO strings sort by time
        assert document["file_size_kb"] >= 0
        assert document["created_date"] <= document["updated_date"]


def test_demo_expected_results_match_section_9(demo_dir: Path) -> None:
    expected = json.loads(
        (demo_dir / "expected" / "demo_expected_results.json").read_text("utf-8")
    )
    assert expected["reporting_date"] == "2026-12-30"
    assert expected["silver_documents"] == 4
    assert {
        d["document_id"]: d["expected_owner_flag"] for d in expected["documents"]
    } == {
        "DOC001": "INACTIVE_OWNER",
        "DOC002": "VALID",
        "DOC003": "MISSING_OWNER",
        "DOC004": "VALID",
    }
    assert expected["active_ownership_exceptions"] == [
        {
            "department_id": "DEP001",
            "owner_flag": "INACTIVE_OWNER",
            "affected_documents": 1,
        },
        {
            "department_id": "DEP002",
            "owner_flag": "MISSING_OWNER",
            "affected_documents": 1,
        },
    ]
    assert expected["replay"] == {"current_documents": 4, "active_exceptions": 2}


def test_demo_source_rows_produce_the_expected_owner_flags(demo_dir: Path) -> None:
    """Derive the flags from the source files independently of the generator."""
    data = read_variant(demo_dir, "clean")
    status = {e["employee_id"]: e["employment_status"] for e in data["employees"]}

    def owner_flag(owner_id: str | None) -> str:
        if owner_id is None:
            return "MISSING_OWNER"
        if owner_id not in status:
            return "INVALID_OWNER"
        return "VALID" if status[owner_id] == "ACTIVE" else "INACTIVE_OWNER"

    expected = json.loads(
        (demo_dir / "expected" / "demo_expected_results.json").read_text("utf-8")
    )
    flags = {d["document_id"]: owner_flag(d["owner_id"]) for d in data["documents"]}
    assert flags == {
        d["document_id"]: d["expected_owner_flag"] for d in expected["documents"]
    }

    active_exceptions = Counter(
        (d["department_id"], flags[d["document_id"]])
        for d in data["documents"]
        if d["document_status"] == "ACTIVE" and flags[d["document_id"]] != "VALID"
    )
    assert active_exceptions == {
        ("DEP001", "INACTIVE_OWNER"): 1,
        ("DEP002", "MISSING_OWNER"): 1,
    }


def test_demo_dates_follow_the_reference_date(tmp_path: Path) -> None:
    result = generate(PROFILES["demo"], tmp_path, 42, date(2027, 3, 1))
    employees = read_variant(result.output_dir, "clean")["employees"]
    assert employees[0]["exit_date"] == "2027-02-19"  # ten days before


def test_demo_is_fixed_regardless_of_seed(tmp_path: Path) -> None:
    first = generate(PROFILES["demo"], tmp_path / "a", 42, DEFAULT_REFERENCE_DATE)
    second = generate(PROFILES["demo"], tmp_path / "b", 7, DEFAULT_REFERENCE_DATE)
    checksums = [
        {f["path"]: f["sha256"] for f in result.summary["files"]}
        for result in (first, second)
    ]
    assert checksums[0] == checksums[1]


def test_demo_refuses_fault_injection(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="demo fixture already contains"):
        generate(PROFILES["demo"], tmp_path, 42, DEFAULT_REFERENCE_DATE, inject=True)
    assert not any(tmp_path.iterdir())
