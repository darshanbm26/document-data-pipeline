"""Controlled fault injection into a copy of a validated clean fixture.

The clean files are never changed. Faulty files are streamed line by line from
the clean ones, so even the scale profile is processed with constant memory.
Unchanged lines are copied byte for byte.

Faults (architecture sections 4, 13, 18 and 20), each on its own ACTIVE
document so that one fault does not cause another:

| Fault                         | Rule code           | Expected outcome     |
|-------------------------------|---------------------|----------------------|
| Duplicated activity event     | DUPLICATE_EVENT     | DUPLICATE            |
| Resigned document owner       | INACTIVE_OWNER      | FLAGGED              |
| Missing document owner        | MISSING_OWNER       | FLAGGED              |
| Invalid retention date        | INVALID_DATE        | REJECTED             |
| Missing required registration | MISSING_RMS         | RECONCILIATION_ISSUE |
| RMS-only orphan record        | MISSING_DMS         | RECONCILIATION_ISSUE |
| Document version gap          | VERSION_GAP         | FLAGGED              |
| Incompatible archive state    | ARCHIVE_CONFLICT    | RECONCILIATION_ISSUE |

Rows that MySQL constraints would refuse (a version number of 0 and a negative
size) are written only to ``test_extracts/``, never to a loadable source
folder (section 4).
"""

from __future__ import annotations

import json
import shutil
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from data_generator.common import add_years, format_timestamp, reference_datetime
from data_generator.dms import DocumentPlan, document_id, version_id
from data_generator.ems import ACTIVE
from data_generator.rms import record_id
from data_generator.wms import ActivityPlan, activity_id
from data_generator.writer import DATASET_FILES, dataset_path, json_line

MIN_VERSIONS_FOR_GAP = 3  # remove version 2, keep 1 and the current version

FLAGGED = "FLAGGED"
REJECTED = "REJECTED"
DUPLICATE = "DUPLICATE"
RECONCILIATION_ISSUE = "RECONCILIATION_ISSUE"


class FaultSelectionError(ValueError):
    """Raised when a profile has no suitable row for a required fault."""


@dataclass(frozen=True)
class FaultTargets:
    """Zero-based document positions and keys chosen for each fault."""

    duplicate_event: int
    resigned_owner: int
    missing_owner: int
    invalid_date: int
    missing_registration: int
    version_gap: int
    archive_conflict: int
    invalid_versions: int
    resigned_employee_id: str
    active_employee_id: str
    document_count: int
    version_count: int
    version_offsets: tuple[int, int]  # (version_gap, invalid_versions) offsets
    invalid_versions_current: int
    duplicate_activity_number: int


def select_targets(
    documents: DocumentPlan,
    activities: ActivityPlan,
    employees: list[dict[str, Any]],
) -> FaultTargets:
    """Pick the first suitable ACTIVE documents, in identifier order."""
    active = [i for i in range(len(documents)) if documents.status(i) == "ACTIVE"]
    gap_candidates = [
        i for i in active if documents.version_counts[i] >= MIN_VERSIONS_FOR_GAP
    ]
    if not gap_candidates:
        raise FaultSelectionError("No ACTIVE document has at least three versions")
    gap = gap_candidates[0]
    others = [i for i in active if i != gap]
    if len(others) < 7:
        raise FaultSelectionError("At least eight ACTIVE documents are needed")
    resigned = sorted(
        e["employee_id"] for e in employees if e["employment_status"] == "RESIGNED"
    )
    if not resigned:
        raise FaultSelectionError("No RESIGNED employee to use as an inactive owner")
    active_employee = min(
        e["employee_id"] for e in employees if e["employment_status"] == ACTIVE
    )
    dup, resigned_doc, missing_owner, bad_date, missing_rms, conflict, invalid = others[
        :7
    ]
    return FaultTargets(
        duplicate_event=dup,
        resigned_owner=resigned_doc,
        missing_owner=missing_owner,
        invalid_date=bad_date,
        missing_registration=missing_rms,
        version_gap=gap,
        archive_conflict=conflict,
        invalid_versions=invalid,
        resigned_employee_id=resigned[0],
        active_employee_id=active_employee,
        document_count=len(documents),
        version_count=int(documents.version_counts.sum()),
        version_offsets=(
            int(documents.version_offsets[gap]),
            int(documents.version_offsets[invalid]),
        ),
        invalid_versions_current=int(documents.version_counts[invalid]),
        # The document's first activity, its CREATED event.
        duplicate_activity_number=int(activities.activity_offsets[dup]) + 1,
    )


def _entry(
    dataset: str,
    affected_id: str,
    key_field: str,
    document: str | None,
    field: str | None,
    rule: str,
    outcome: str,
    clean_value: Any,
    injected_value: Any,
    notes: str,
    variant: str = "faulty",
) -> dict[str, Any]:
    return {
        "dataset": dataset,
        "variant": variant,
        "affected_id": affected_id,
        "key_field": key_field,
        "document_id": document,
        "field": field,
        "expected_rule": rule,
        "expected_outcome": outcome,
        "clean_value": clean_value,
        "injected_value": injected_value,
        "notes": notes,
    }


def _transform(
    source: Path,
    target: Path,
    key: str,
    changes: dict[str, Any],
    append: list[dict[str, Any]] | None = None,
) -> dict[str, dict[str, Any]]:
    """Stream a JSON Lines file, applying per-key changes.

    ``changes[key_value]`` is ``None`` to drop the row, ``"duplicate"`` to
    write it twice, a dict of field replacements, or a function that returns
    the replacements for the clean row. Returns the clean rows that were
    changed, keyed by identifier.
    """
    target.parent.mkdir(parents=True, exist_ok=True)
    seen: dict[str, dict[str, Any]] = {}
    with (
        source.open(encoding="utf-8") as reader,
        target.open("x", encoding="utf-8", newline="") as writer,
    ):
        for line in reader:
            row = json.loads(line)
            identifier = row[key]
            if identifier not in changes:
                writer.write(line)
                continue
            seen[identifier] = row
            change = changes[identifier]
            if change is None:
                continue
            if change == "duplicate":
                writer.write(line)
                writer.write(line)
                continue
            replacements = change(row) if callable(change) else change
            writer.write(json_line({**row, **replacements}))
        for row in append or []:
            writer.write(json_line(row))
    missing = set(changes) - set(seen)
    if missing:
        raise FaultSelectionError(f"{source.name}: fault targets not found: {missing}")
    return seen


def inject_faults(
    clean_dir: Path,
    faulty_dir: Path,
    extracts_dir: Path,
    targets: FaultTargets,
    reference_date: date,
) -> list[dict[str, Any]]:
    """Write the faulty copy and test extracts. Returns expected-error entries."""
    reference = reference_datetime(reference_date)
    entries: list[dict[str, Any]] = []

    # EMS: unchanged. The inactive owner fault reuses an existing RESIGNED
    # employee, so no employee row is altered.
    for dataset in ("departments", "employees"):
        target = dataset_path(faulty_dir, dataset)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(dataset_path(clean_dir, dataset), target)

    # DMS documents: owner faults.
    resigned_doc = document_id(targets.resigned_owner)
    missing_owner_doc = document_id(targets.missing_owner)
    clean_docs = _transform(
        dataset_path(clean_dir, "documents"),
        dataset_path(faulty_dir, "documents"),
        "document_id",
        {
            resigned_doc: {"owner_id": targets.resigned_employee_id},
            missing_owner_doc: {"owner_id": None},
        },
    )
    entries.append(
        _entry(
            "documents",
            resigned_doc,
            "document_id",
            resigned_doc,
            "owner_id",
            "INACTIVE_OWNER",
            FLAGGED,
            clean_docs[resigned_doc]["owner_id"],
            targets.resigned_employee_id,
            f"Owner replaced by RESIGNED employee {targets.resigned_employee_id}. "
            "Silver keeps the document and flags it.",
        )
    )
    entries.append(
        _entry(
            "documents",
            missing_owner_doc,
            "document_id",
            missing_owner_doc,
            "owner_id",
            "MISSING_OWNER",
            FLAGGED,
            clean_docs[missing_owner_doc]["owner_id"],
            None,
            "Owner set to null. Silver keeps the document and flags it. Version 1 "
            "keeps the original modified_by, which is a valid active employee.",
        )
    )

    # DMS versions: remove version 2 of a document with at least three versions.
    gap_doc = document_id(targets.version_gap)
    gap_version = version_id(targets.version_offsets[0] + 2)
    _transform(
        dataset_path(clean_dir, "document_versions"),
        dataset_path(faulty_dir, "document_versions"),
        "version_id",
        {gap_version: None},
    )
    entries.append(
        _entry(
            "document_versions",
            gap_version,
            "version_id",
            gap_doc,
            "version_number",
            "VERSION_GAP",
            FLAGGED,
            2,
            None,
            "Version 2 removed. current_version still equals the highest remaining "
            "version, so no VERSION_MISMATCH is expected. No activity references "
            "version 2.",
        )
    )

    # RMS records: invalid date, missing registration, archive conflict, orphan.
    bad_date_doc = document_id(targets.invalid_date)
    bad_date_record = record_id(targets.invalid_date)
    missing_doc = document_id(targets.missing_registration)
    missing_record = record_id(targets.missing_registration)
    conflict_doc = document_id(targets.archive_conflict)
    conflict_record = record_id(targets.archive_conflict)
    orphan_record = record_id(targets.document_count)
    orphan_doc = document_id(targets.document_count)  # never generated
    orphan_start = reference_date - timedelta(days=400)
    orphan = {
        "record_id": orphan_record,
        "document_id": orphan_doc,
        "retention_years": 7,
        "classification": "INTERNAL",
        "archive_status": "ACTIVE",
        "legal_hold": False,
        "retention_start_date": orphan_start.isoformat(),
        "retention_end_date": add_years(orphan_start, 7).isoformat(),
        "last_updated": format_timestamp(reference - timedelta(days=2)),
    }
    clean_records = _transform(
        dataset_path(clean_dir, "records"),
        dataset_path(faulty_dir, "records"),
        "record_id",
        {
            bad_date_record: _impossible_end_date,
            missing_record: None,
            conflict_record: {"archive_status": "ARCHIVED"},
        },
        append=[orphan],
    )
    clean_end = clean_records[bad_date_record]["retention_end_date"]
    invalid_end = _impossible_end_date(clean_records[bad_date_record])[
        "retention_end_date"
    ]
    entries.extend(
        [
            _entry(
                "records",
                bad_date_record,
                "record_id",
                bad_date_doc,
                "retention_end_date",
                "INVALID_DATE",
                REJECTED,
                clean_end,
                invalid_end,
                "Impossible calendar date. Silver quarantines the record. Secondary "
                f"effect: {bad_date_doc} then has a quarantined RMS counterpart, "
                "which reconciliation reports separately from MISSING_RMS "
                "(section 20).",
            ),
            _entry(
                "records",
                missing_record,
                "record_id",
                missing_doc,
                None,
                "MISSING_RMS",
                RECONCILIATION_ISSUE,
                missing_record,
                None,
                "Registration removed for an ACTIVE document, which requires one.",
            ),
            _entry(
                "records",
                orphan_record,
                "record_id",
                orphan_doc,
                None,
                "MISSING_DMS",
                RECONCILIATION_ISSUE,
                None,
                orphan_record,
                f"RMS-only record for {orphan_doc}, which does not exist in DMS.",
            ),
            _entry(
                "records",
                conflict_record,
                "record_id",
                conflict_doc,
                "archive_status",
                "ARCHIVE_CONFLICT",
                RECONCILIATION_ISSUE,
                clean_records[conflict_record]["archive_status"],
                "ARCHIVED",
                "DMS status ACTIVE but RMS ARCHIVED.",
            ),
        ]
    )

    # WMS: repeat one event as an exact duplicate line.
    dup_doc = document_id(targets.duplicate_event)
    dup_activity = activity_id(targets.duplicate_activity_number)
    _transform(
        dataset_path(clean_dir, "document_activities"),
        dataset_path(faulty_dir, "document_activities"),
        "activity_id",
        {dup_activity: "duplicate"},
    )
    entries.append(
        _entry(
            "document_activities",
            dup_activity,
            "activity_id",
            dup_doc,
            None,
            "DUPLICATE_EVENT",
            DUPLICATE,
            1,
            2,
            "Exact duplicate line directly after the original. Silver collapses it "
            "and counts one duplicate.",
        )
    )

    entries.extend(_write_test_extracts(extracts_dir, targets, reference))
    return entries


def _impossible_end_date(record: dict[str, Any]) -> dict[str, str]:
    """30 February of the clean end year: a YYYY-MM-DD string that never exists."""
    return {"retention_end_date": f"{record['retention_end_date'][:4]}-02-30"}


def _write_test_extracts(
    extracts_dir: Path, targets: FaultTargets, reference: datetime
) -> list[dict[str, Any]]:
    """Rows MySQL would refuse, for future extract-level tests only."""
    invalid_doc = document_id(targets.invalid_versions)
    zero_version = version_id(targets.version_count + 1)
    negative_size = version_id(targets.version_count + 2)
    modified = format_timestamp(reference - timedelta(days=1))
    rows = [
        {
            "version_id": zero_version,
            "document_id": invalid_doc,
            "version_number": 0,
            "modified_by": targets.active_employee_id,
            "modified_date": modified,
            "file_size_kb": 100,
            "change_description": "Synthetic invalid row: version number 0",
        },
        {
            "version_id": negative_size,
            "document_id": invalid_doc,
            "version_number": targets.invalid_versions_current + 1,
            "modified_by": targets.active_employee_id,
            "modified_date": modified,
            "file_size_kb": -1,
            "change_description": "Synthetic invalid row: negative file size",
        },
    ]
    path = dataset_path(extracts_dir, "document_versions")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8", newline="") as writer:
        for row in rows:
            writer.write(json_line(row))
    note = (
        "Violates a MySQL CHECK constraint, so it exists only in test_extracts and "
        "is never loaded into MySQL. Append it to an extract to test quarantine."
    )
    return [
        _entry(
            "document_versions",
            zero_version,
            "version_id",
            invalid_doc,
            "version_number",
            "NONPOSITIVE_VERSION",
            REJECTED,
            None,
            0,
            note,
            variant="test_extract",
        ),
        _entry(
            "document_versions",
            negative_size,
            "version_id",
            invalid_doc,
            "file_size_kb",
            "NEGATIVE_SIZE",
            REJECTED,
            None,
            -1,
            note + " Its version number follows the current version; because it is "
            "rejected, no VERSION_MISMATCH is expected.",
            variant="test_extract",
        ),
    ]


def expected_row_counts(clean_counts: dict[str, int]) -> dict[str, dict[str, int]]:
    """Clean and faulty row counts per dataset after the faults above."""
    delta = {
        "departments": 0,
        "employees": 0,
        "documents": 0,
        "document_versions": -1,  # version gap
        "records": 0,  # one registration removed, one orphan added
        "document_activities": 1,  # one duplicate event
    }
    return {
        dataset: {"clean": count, "faulty": count + delta[dataset]}
        for dataset, count in clean_counts.items()
        if dataset in DATASET_FILES
    }
