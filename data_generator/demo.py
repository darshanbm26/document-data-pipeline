"""The first demo acceptance fixture (architecture section 9).

Rows are written out explicitly instead of being drawn at random, so the seed
has no effect on the demo. Dates are offsets from the reference date: with the
default 2026-12-30 EMP001 resigned on 2026-12-20, and every document was
created before that.

DOC001 (resigned owner) and DOC003 (no owner) are intended business
exceptions. They are valid source rows that Silver must keep and flag, so
they are part of the demo source data, not injected faults.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from typing import Any

from data_generator.common import format_timestamp


def _at(reference_date: date, days_before: int, hour: int) -> datetime:
    return datetime.combine(reference_date - timedelta(days=days_before), time(hour))


def build_demo_fixture(reference_date: date) -> dict[str, list[dict[str, Any]]]:
    """Return the demo departments, employees and documents."""

    def days_before(days: int) -> date:
        return reference_date - timedelta(days=days)

    departments = [
        {
            "department_id": "DEP001",
            "department_name": "Underwriting",
            "business_unit": "General Insurance",
            "department_head_id": "EMP002",
            "location": "Mumbai",
            "department_status": "ACTIVE",
            "created_date": days_before(3_650),
            "last_updated": _at(reference_date, 30, 9),
        },
        {
            "department_id": "DEP002",
            "department_name": "HR",
            "business_unit": "Corporate Services",
            "department_head_id": "EMP003",
            "location": "Pune",
            "department_status": "ACTIVE",
            "created_date": days_before(3_650),
            "last_updated": _at(reference_date, 30, 9),
        },
    ]
    employees = [
        {
            "employee_id": "EMP001",
            "employee_name": "Asha Rao",
            "department_id": "DEP001",
            "designation": "Senior Underwriter",
            "location": "Mumbai",
            "joining_date": days_before(2_190),
            "employment_status": "RESIGNED",
            "exit_date": days_before(10),  # 2026-12-20 for the default date
            "last_updated": _at(reference_date, 10, 18),
        },
        {
            "employee_id": "EMP002",
            "employee_name": "Vikram Nair",
            "department_id": "DEP001",
            "designation": "Department Manager",
            "location": "Mumbai",
            "joining_date": days_before(2_920),
            "employment_status": "ACTIVE",
            "exit_date": None,
            "last_updated": _at(reference_date, 30, 9),
        },
        {
            "employee_id": "EMP003",
            "employee_name": "Meera Iyer",
            "department_id": "DEP002",
            "designation": "Department Manager",
            "location": "Pune",
            "joining_date": days_before(2_555),
            "employment_status": "ACTIVE",
            "exit_date": None,
            "last_updated": _at(reference_date, 30, 9),
        },
    ]

    def document(
        number: int,
        name: str,
        document_type: str,
        department_id: str,
        owner_id: str | None,
        status: str,
        created_days_before: int,
        expiry_date: date | None,
    ) -> dict[str, Any]:
        created = _at(reference_date, created_days_before, 10)
        return {
            "document_id": f"DOC{number:03d}",
            "document_name": name,
            "document_type": document_type,
            "department_id": department_id,
            "owner_id": owner_id,
            "created_date": created,
            "updated_date": created + timedelta(days=2),
            "expiry_date": expiry_date,
            "document_status": status,
            "current_version": 1,
            "file_format": "PDF",
            "file_size_kb": 256 * number,
        }

    documents = [
        document(
            1,
            "Motor Underwriting Guidelines",
            "UNDERWRITING_REPORT",
            "DEP001",
            "EMP001",
            "ACTIVE",
            60,
            reference_date + timedelta(days=365),
        ),
        document(
            2,
            "Home Insurance Proposal Checklist",
            "PROPOSAL_FORM",
            "DEP001",
            "EMP002",
            "ACTIVE",
            55,
            reference_date + timedelta(days=180),
        ),
        document(
            3,
            "Employee Onboarding Policy",
            "COMPLIANCE_CERTIFICATE",
            "DEP002",
            None,
            "ACTIVE",
            50,
            None,
        ),
        document(
            4,
            "Archived Leave Policy 2025",
            "COMPLIANCE_CERTIFICATE",
            "DEP002",
            "EMP003",
            "ARCHIVED",
            45,
            None,
        ),
    ]
    return {"departments": departments, "employees": employees, "documents": documents}


# Expected owner flag per document, copied from the table in section 9.
DEMO_EXPECTED_OWNER_FLAGS = {
    "DOC001": "INACTIVE_OWNER",
    "DOC002": "VALID",
    "DOC003": "MISSING_OWNER",
    "DOC004": "VALID",
}
# Active documents with an ownership exception, counted per department.
DEMO_EXPECTED_ACTIVE_EXCEPTIONS = (
    {
        "department_id": "DEP001",
        "owner_flag": "INACTIVE_OWNER",
        "affected_documents": 1,
    },
    {"department_id": "DEP002", "owner_flag": "MISSING_OWNER", "affected_documents": 1},
)


def build_demo_expected_results(reference_date: date) -> dict[str, Any]:
    """Expected answers for future Silver and Gold checks (kept out of sources)."""
    fixture = build_demo_fixture(reference_date)
    return {
        "profile": "demo",
        "reporting_date": reference_date.isoformat(),
        "reporting_timestamp_utc": format_timestamp(
            datetime.combine(reference_date, time.min)
        ),
        "silver_documents": len(fixture["documents"]),
        "documents": [
            {
                "document_id": doc["document_id"],
                "department_id": doc["department_id"],
                "owner_id": doc["owner_id"],
                "document_status": doc["document_status"],
                "expected_owner_flag": DEMO_EXPECTED_OWNER_FLAGS[doc["document_id"]],
            }
            for doc in fixture["documents"]
        ],
        "active_ownership_exceptions": list(DEMO_EXPECTED_ACTIVE_EXCEPTIONS),
        "replay": {"current_documents": 4, "active_exceptions": 2},
        "notes": (
            "Count documents, not people. DOC004 is ARCHIVED and contributes no "
            "active issue. Replaying the identical batch must leave these counts "
            "unchanged."
        ),
    }
