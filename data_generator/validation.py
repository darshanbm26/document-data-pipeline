"""Validation of clean fixtures before they are written or copied for faults.

These checks confirm that the generator kept its own promises: valid linked
rows, exact counts, chronological history. They are not the Silver data
quality rules of T8, which will run in Databricks on delivered data.

Identifiers are generated in strictly increasing order with fixed widths, so
uniqueness is checked by comparing each identifier with the previous one.
That keeps memory constant for the scale profile.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

from data_generator.common import add_years
from data_generator.dms import APPROVED_STATUSES, DOCUMENT_STATUSES
from data_generator.ems import (
    ACTIVE,
    DEPARTMENT_STATUSES,
    EMPLOYMENT_STATUSES,
    EmsIndex,
)
from data_generator.rms import (
    ARCHIVE_STATUS_BY_DOCUMENT_STATUS,
    CLASSIFICATIONS,
)
from data_generator.wms import (
    ACTIVITY_TYPES,
    APPROVED,
    CREATED,
    DECISION_TYPES,
    REJECTED,
    SUBMITTED,
    WORKFLOW_TYPES,
)

MAX_REPORTED_PROBLEMS = 20


class FixtureValidationError(ValueError):
    """Raised when a generated fixture breaks its own contract."""


class Problems:
    """Collects problems and raises them together."""

    def __init__(self) -> None:
        self.messages: list[str] = []

    def check(self, condition: bool, message: str) -> None:
        if not condition:
            self.messages.append(message)

    def raise_if_any(self, context: str) -> None:
        if not self.messages:
            return
        shown = self.messages[:MAX_REPORTED_PROBLEMS]
        more = len(self.messages) - len(shown)
        detail = "\n".join(f"  - {message}" for message in shown)
        suffix = f"\n  ... and {more} more" if more else ""
        raise FixtureValidationError(f"{context} failed validation:\n{detail}{suffix}")


def _check_increasing_ids(
    problems: Problems, rows: list[dict[str, Any]], key: str, dataset: str
) -> None:
    for previous, row in zip(rows, rows[1:], strict=False):
        problems.check(
            row[key] > previous[key],
            f"{dataset}: {row[key]} does not follow {previous[key]} (duplicate)",
        )


def validate_ems(
    departments: list[dict[str, Any]],
    employees: list[dict[str, Any]],
    reference_date: date,
    expected_counts: dict[str, int],
) -> None:
    problems = Problems()
    problems.check(
        len(departments) == expected_counts["departments"],
        f"departments: {len(departments)} rows, expected "
        f"{expected_counts['departments']}",
    )
    problems.check(
        len(employees) == expected_counts["employees"],
        f"employees: {len(employees)} rows, expected {expected_counts['employees']}",
    )
    _check_increasing_ids(problems, departments, "department_id", "departments")
    _check_increasing_ids(problems, employees, "employee_id", "employees")

    by_id = {e["employee_id"]: e for e in employees}
    department_ids = {d["department_id"] for d in departments}
    for employee in employees:
        where = f"employees {employee['employee_id']}"
        problems.check(
            employee["department_id"] in department_ids, f"{where}: unknown department"
        )
        problems.check(
            employee["employment_status"] in EMPLOYMENT_STATUSES,
            f"{where}: invalid status",
        )
        problems.check(employee["joining_date"] < reference_date, f"{where}: joining")
        if employee["employment_status"] == ACTIVE:
            problems.check(employee["exit_date"] is None, f"{where}: active with exit")
        else:
            exit_date = employee["exit_date"]
            problems.check(
                exit_date is not None
                and employee["joining_date"] < exit_date < reference_date,
                f"{where}: exit date must fall between joining and reference date",
            )
        problems.check(
            employee["last_updated"]
            < datetime.combine(reference_date, datetime.min.time()),
            f"{where}: last_updated not before the reference date",
        )

    for department in departments:
        where = f"departments {department['department_id']}"
        problems.check(
            department["department_status"] in DEPARTMENT_STATUSES,
            f"{where}: invalid status",
        )
        head = by_id.get(department["department_head_id"] or "")
        problems.check(
            head is not None
            and head["department_id"] == department["department_id"]
            and head["employment_status"] == ACTIVE,
            f"{where}: head must be an active employee of the department",
        )
    problems.raise_if_any("EMS fixture")


def validate_demo(
    fixture: dict[str, list[dict[str, Any]]], reference_date: date
) -> None:
    """Structural checks only: the demo deliberately has ownership exceptions."""
    validate_ems(
        fixture["departments"],
        fixture["employees"],
        reference_date,
        {"departments": 2, "employees": 3},
    )
    problems = Problems()
    employees = {e["employee_id"]: e for e in fixture["employees"]}
    resignation = employees["EMP001"]["exit_date"]
    for document in fixture["documents"]:
        where = f"documents {document['document_id']}"
        problems.check(
            document["owner_id"] is None or document["owner_id"] in employees,
            f"{where}: owner must be null or a known employee",
        )
        problems.check(
            document["created_date"].date() < resignation,
            f"{where}: created on or after EMP001 resigned",
        )
        problems.check(document["current_version"] == 1, f"{where}: version")
    problems.raise_if_any("Demo fixture")


class BundleValidator:
    """Checks each document with its versions, record and activities."""

    def __init__(self, ems: EmsIndex, reference: datetime) -> None:
        self.ems = ems
        self.reference = reference
        self.departments = set(ems.department_ids)
        self.active = set(ems.active_employee_ids)
        self.counts = {
            "documents": 0,
            "document_versions": 0,
            "records": 0,
            "document_activities": 0,
        }
        self._last_ids: dict[str, str] = {}
        self._last_workflow = ""

    def _increasing(self, problems: Problems, dataset: str, value: str) -> None:
        previous = self._last_ids.get(dataset, "")
        problems.check(value > previous, f"{dataset}: {value} not after {previous}")
        self._last_ids[dataset] = value

    def validate(
        self,
        document: dict[str, Any],
        versions: list[dict[str, Any]],
        record: dict[str, Any],
        activities: list[dict[str, Any]],
    ) -> None:
        problems = Problems()
        document_id = document["document_id"]
        where = f"document {document_id}"
        status = document["document_status"]
        created = document["created_date"]

        # Document
        self._increasing(problems, "documents", document_id)
        problems.check(status in DOCUMENT_STATUSES, f"{where}: status {status}")
        problems.check(
            document["department_id"] in self.departments, f"{where}: department"
        )
        problems.check(
            document["owner_id"] in self.active, f"{where}: owner not active"
        )
        problems.check(
            created <= document["updated_date"] < self.reference,
            f"{where}: created/updated order",
        )
        problems.check(document["file_size_kb"] >= 0, f"{where}: negative size")
        expiry = document["expiry_date"]
        if expiry is not None:
            problems.check(expiry > created.date(), f"{where}: expiry before creation")
        if status == "EXPIRED":
            problems.check(
                expiry is not None and expiry < self.reference.date(),
                f"{where}: EXPIRED needs a past expiry date",
            )

        # Versions: 1..n without gaps, chronological, consistent with document
        numbers = [v["version_number"] for v in versions]
        problems.check(
            numbers == list(range(1, len(versions) + 1)), f"{where}: version numbers"
        )
        problems.check(
            document["current_version"] == max(numbers, default=0),
            f"{where}: current_version is not the highest version",
        )
        times = [v["modified_date"] for v in versions]
        problems.check(times == sorted(set(times)), f"{where}: version times")
        if versions:
            problems.check(times[0] == created, f"{where}: version 1 time")
            problems.check(
                versions[-1]["file_size_kb"] == document["file_size_kb"],
                f"{where}: size differs from latest version",
            )
            problems.check(
                document["updated_date"] >= times[-1], f"{where}: updated_date"
            )
        for version in versions:
            self._increasing(problems, "document_versions", version["version_id"])
            problems.check(version["document_id"] == document_id, f"{where}: parent")
            problems.check(version["file_size_kb"] >= 0, f"{where}: version size")
            problems.check(
                version["modified_by"] in self.active, f"{where}: version modifier"
            )

        # Record: one compatible registration per document
        self._increasing(problems, "records", record["record_id"])
        problems.check(record["document_id"] == document_id, f"{where}: record link")
        problems.check(record["retention_years"] > 0, f"{where}: retention years")
        problems.check(
            record["classification"] in CLASSIFICATIONS, f"{where}: classification"
        )
        problems.check(
            record["archive_status"] == ARCHIVE_STATUS_BY_DOCUMENT_STATUS[status],
            f"{where}: archive status incompatible with {status}",
        )
        problems.check(isinstance(record["legal_hold"], bool), f"{where}: legal hold")
        problems.check(
            record["retention_end_date"]
            == add_years(record["retention_start_date"], record["retention_years"]),
            f"{where}: retention dates",
        )
        problems.check(record["last_updated"] < self.reference, f"{where}: record time")

        # Activities: chronological, valid references, logical workflow order
        version_numbers = set(numbers)
        activity_times = [a["activity_timestamp"] for a in activities]
        problems.check(
            activity_times == sorted(activity_times), f"{where}: activity order"
        )
        problems.check(
            bool(activities) and activities[0]["activity_type"] == CREATED,
            f"{where}: first activity must be CREATED",
        )
        workflows: dict[str, list[str]] = {}
        for activity in activities:
            self._increasing(problems, "document_activities", activity["activity_id"])
            problems.check(activity["document_id"] == document_id, f"{where}: link")
            problems.check(
                activity["version_number"] in version_numbers, f"{where}: version ref"
            )
            problems.check(
                activity["performed_by"] in self.active, f"{where}: activity actor"
            )
            problems.check(
                created <= activity["activity_timestamp"] < self.reference,
                f"{where}: activity time",
            )
            problems.check(
                activity["activity_type"] in ACTIVITY_TYPES, f"{where}: activity type"
            )
            problems.check(
                isinstance(activity["details"], dict), f"{where}: nested details"
            )
            workflow = activity["workflow_id"]
            is_workflow_event = activity["activity_type"] in WORKFLOW_TYPES
            problems.check(
                (workflow is not None) == is_workflow_event,
                f"{where}: workflow_id only on workflow events",
            )
            if workflow is not None:
                if workflow not in workflows:
                    problems.check(
                        workflow > self._last_workflow, f"{where}: workflow order"
                    )
                    self._last_workflow = workflow
                workflows.setdefault(workflow, []).append(activity["activity_type"])

        attempts = list(workflows.values())
        for attempt in attempts:
            problems.check(
                attempt in ([SUBMITTED], [SUBMITTED, APPROVED], [SUBMITTED, REJECTED]),
                f"{where}: workflow sequence {attempt}",
            )
        for attempt in attempts[:-1]:
            problems.check(
                attempt[-1] in DECISION_TYPES, f"{where}: earlier attempt left open"
            )
        final = attempts[-1] if attempts else []
        if status in APPROVED_STATUSES:
            problems.check(final == [SUBMITTED, APPROVED], f"{where}: not approved")
        elif status == "PENDING":
            problems.check(final == [SUBMITTED], f"{where}: pending needs open attempt")
        else:
            problems.check(
                final in ([], [SUBMITTED, REJECTED]), f"{where}: draft workflow"
            )

        problems.raise_if_any(f"Clean fixture ({where})")
        self.counts["documents"] += 1
        self.counts["document_versions"] += len(versions)
        self.counts["records"] += 1
        self.counts["document_activities"] += len(activities)

    def finish(self, expected_counts: dict[str, int]) -> None:
        problems = Problems()
        for dataset, actual in self.counts.items():
            problems.check(
                actual == expected_counts[dataset],
                f"{dataset}: {actual} rows, expected {expected_counts[dataset]}",
            )
        problems.raise_if_any("Clean fixture counts")
