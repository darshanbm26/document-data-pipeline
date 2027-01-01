"""Fault injection into the small profile and the expected-errors manifest."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from data_generator.generator import generate
from data_generator.profiles import DEFAULT_REFERENCE_DATE, PROFILES
from tests.unit.fixture_reader import SOURCE_FILES, read_rows

Data = dict[str, list[dict[str, Any]]]

EXPECTED_RULES = {
    "DUPLICATE_EVENT": "DUPLICATE",
    "INACTIVE_OWNER": "FLAGGED",
    "MISSING_OWNER": "FLAGGED",
    "INVALID_DATE": "REJECTED",
    "MISSING_RMS": "RECONCILIATION_ISSUE",
    "MISSING_DMS": "RECONCILIATION_ISSUE",
    "VERSION_GAP": "FLAGGED",
    "ARCHIVE_CONFLICT": "RECONCILIATION_ISSUE",
    "NONPOSITIVE_VERSION": "REJECTED",
    "NEGATIVE_SIZE": "REJECTED",
}
MANIFEST_FIELDS = {
    "dataset",
    "variant",
    "affected_id",
    "key_field",
    "document_id",
    "field",
    "expected_rule",
    "expected_outcome",
    "clean_value",
    "injected_value",
    "notes",
}


def fault(manifest: dict[str, Any], rule: str) -> dict[str, Any]:
    (entry,) = [f for f in manifest["faults"] if f["expected_rule"] == rule]
    return entry


def by_key(rows: list[dict[str, Any]], key: str) -> dict[str, dict[str, Any]]:
    return {row[key]: row for row in rows}


def test_manifest_lists_every_required_fault_once(
    small_expected_errors: dict[str, Any],
) -> None:
    rules = {
        f["expected_rule"]: f["expected_outcome"]
        for f in small_expected_errors["faults"]
    }
    assert rules == EXPECTED_RULES
    for entry in small_expected_errors["faults"]:
        assert set(entry) == MANIFEST_FIELDS


def test_each_fault_targets_a_distinct_active_document(
    small_expected_errors: dict[str, Any], small_clean: Data
) -> None:
    status = {d["document_id"]: d["document_status"] for d in small_clean["documents"]}
    targeted = [
        f["document_id"]
        for f in small_expected_errors["faults"]
        if f["expected_rule"] not in {"MISSING_DMS", "NEGATIVE_SIZE"}
    ]
    assert len(targeted) == len(set(targeted))  # no document has two faults
    assert all(status[document_id] == "ACTIVE" for document_id in targeted)


def test_faulty_row_counts_match_manifest(
    small_expected_errors: dict[str, Any], small_clean: Data, small_faulty: Data
) -> None:
    counts = small_expected_errors["expected_row_counts"]
    for dataset in SOURCE_FILES:
        assert len(small_clean[dataset]) == counts[dataset]["clean"]
        assert len(small_faulty[dataset]) == counts[dataset]["faulty"]


def test_inactive_owner_fault(
    small_expected_errors: dict[str, Any], small_clean: Data, small_faulty: Data
) -> None:
    entry = fault(small_expected_errors, "INACTIVE_OWNER")
    employees = by_key(small_clean["employees"], "employee_id")
    clean = by_key(small_clean["documents"], "document_id")[entry["affected_id"]]
    faulty = by_key(small_faulty["documents"], "document_id")[entry["affected_id"]]
    assert clean["owner_id"] == entry["clean_value"]
    assert faulty["owner_id"] == entry["injected_value"]
    assert employees[faulty["owner_id"]]["employment_status"] == "RESIGNED"
    assert {**faulty, "owner_id": clean["owner_id"]} == clean  # nothing else changed


def test_missing_owner_fault(
    small_expected_errors: dict[str, Any], small_clean: Data, small_faulty: Data
) -> None:
    entry = fault(small_expected_errors, "MISSING_OWNER")
    clean = by_key(small_clean["documents"], "document_id")[entry["affected_id"]]
    faulty = by_key(small_faulty["documents"], "document_id")[entry["affected_id"]]
    assert clean["owner_id"] == entry["clean_value"] is not None
    assert faulty["owner_id"] is None


def test_version_gap_fault(
    small_expected_errors: dict[str, Any], small_clean: Data, small_faulty: Data
) -> None:
    entry = fault(small_expected_errors, "VERSION_GAP")
    document_id = entry["document_id"]
    clean_numbers = [
        v["version_number"]
        for v in small_clean["document_versions"]
        if v["document_id"] == document_id
    ]
    faulty_numbers = [
        v["version_number"]
        for v in small_faulty["document_versions"]
        if v["document_id"] == document_id
    ]
    assert len(clean_numbers) >= 3
    assert faulty_numbers == [n for n in clean_numbers if n != 2]
    assert entry["affected_id"] not in {
        v["version_id"] for v in small_faulty["document_versions"]
    }
    # current_version still equals the highest remaining version: no mismatch.
    document = by_key(small_faulty["documents"], "document_id")[document_id]
    assert document["current_version"] == max(faulty_numbers)
    # No activity references the removed version (no cascading fault).
    assert not [
        a
        for a in small_faulty["document_activities"]
        if a["document_id"] == document_id and a["version_number"] == 2
    ]


def test_invalid_retention_date_fault(
    small_expected_errors: dict[str, Any], small_clean: Data, small_faulty: Data
) -> None:
    entry = fault(small_expected_errors, "INVALID_DATE")
    clean = by_key(small_clean["records"], "record_id")[entry["affected_id"]]
    faulty = by_key(small_faulty["records"], "record_id")[entry["affected_id"]]
    assert clean["retention_end_date"] == entry["clean_value"]
    date.fromisoformat(clean["retention_end_date"])
    assert faulty["retention_end_date"] == entry["injected_value"]
    assert faulty["retention_end_date"].endswith("-02-30")
    with pytest.raises(ValueError):
        date.fromisoformat(faulty["retention_end_date"])


def test_missing_registration_and_orphan_record_faults(
    small_expected_errors: dict[str, Any], small_clean: Data, small_faulty: Data
) -> None:
    missing = fault(small_expected_errors, "MISSING_RMS")
    orphan = fault(small_expected_errors, "MISSING_DMS")
    faulty_links = {r["document_id"] for r in small_faulty["records"]}
    clean_documents = {d["document_id"] for d in small_clean["documents"]}
    assert missing["document_id"] in clean_documents
    assert missing["document_id"] not in faulty_links
    assert orphan["document_id"] in faulty_links
    assert orphan["document_id"] not in clean_documents
    assert orphan["document_id"] not in {
        d["document_id"] for d in small_faulty["documents"]
    }
    assert small_faulty["records"][-1]["record_id"] == orphan["affected_id"]


def test_archive_conflict_fault(
    small_expected_errors: dict[str, Any], small_faulty: Data
) -> None:
    entry = fault(small_expected_errors, "ARCHIVE_CONFLICT")
    record = by_key(small_faulty["records"], "record_id")[entry["affected_id"]]
    document = by_key(small_faulty["documents"], "document_id")[entry["document_id"]]
    assert (document["document_status"], record["archive_status"]) == (
        "ACTIVE",
        "ARCHIVED",
    )
    assert entry["clean_value"] == "ACTIVE"


def test_duplicate_event_fault(
    small_expected_errors: dict[str, Any], small_dir: Path
) -> None:
    entry = fault(small_expected_errors, "DUPLICATE_EVENT")
    lines = (
        (small_dir / "faulty" / SOURCE_FILES["document_activities"])
        .read_text(encoding="utf-8")
        .splitlines()
    )
    matches = [i for i, line in enumerate(lines) if f'"{entry["affected_id"]}"' in line]
    assert len(matches) == 2 and matches[1] == matches[0] + 1
    assert lines[matches[0]] == lines[matches[1]]  # exact duplicate


def test_unaffected_rows_are_byte_identical(
    small_expected_errors: dict[str, Any], small_dir: Path
) -> None:
    affected = {f["affected_id"] for f in small_expected_errors["faults"]}
    affected |= {f["document_id"] for f in small_expected_errors["faults"]}
    for relative in SOURCE_FILES.values():
        clean = (small_dir / "clean" / relative).read_text("utf-8").splitlines()
        faulty = (small_dir / "faulty" / relative).read_text("utf-8").splitlines()
        untouched_clean = [
            line for line in clean if not any(a in line for a in affected)
        ]
        untouched_faulty = [
            line for line in faulty if not any(a in line for a in affected)
        ]
        assert untouched_clean == untouched_faulty


def test_mysql_impossible_rows_exist_only_in_test_extracts(
    small_expected_errors: dict[str, Any], small_dir: Path
) -> None:
    rows = read_rows(small_dir / "test_extracts" / "dms" / "document_versions.jsonl")
    assert [r["version_number"] for r in rows][0] == 0
    assert rows[1]["file_size_kb"] == -1
    extract_ids = {r["version_id"] for r in rows}
    entries = [
        f for f in small_expected_errors["faults"] if f["variant"] == "test_extract"
    ]
    assert {e["affected_id"] for e in entries} == extract_ids
    for variant in ("clean", "faulty"):
        versions = read_rows(small_dir / variant / SOURCE_FILES["document_versions"])
        assert all(v["version_number"] > 0 and v["file_size_kb"] >= 0 for v in versions)
        assert extract_ids.isdisjoint(v["version_id"] for v in versions)


def test_expected_answers_are_outside_source_folders(small_dir: Path) -> None:
    for variant in ("clean", "faulty", "test_extracts"):
        names = {p.name for p in (small_dir / variant).rglob("*")}
        assert not any(name.startswith("expected") for name in names)
    assert (small_dir / "expected" / "expected_errors.json").is_file()


def test_clean_fixture_is_unchanged_by_fault_injection(
    tmp_path: Path, small_dir: Path
) -> None:
    without = generate(PROFILES["small"], tmp_path, 42, DEFAULT_REFERENCE_DATE)
    with_faults = json.loads((small_dir / "generation_summary.json").read_text("utf-8"))

    def clean_checksums(files: list[dict[str, Any]]) -> dict[str, str]:
        return {f["path"]: f["sha256"] for f in files if f["path"].startswith("clean/")}

    assert clean_checksums(without.summary["files"]) == clean_checksums(
        with_faults["files"]
    )
    assert not (without.output_dir / "faulty").exists()
