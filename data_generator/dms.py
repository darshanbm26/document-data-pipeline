"""DMS (Document Management System): documents and document_versions.

Values follow the MySQL contract in database/001 and 002 (architecture
sections 3 and 12). The loader in mysql_loader.py inserts these rows; this
module never touches a database.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

import numpy as np

from data_generator.common import (
    ONE_MICROSECOND,
    make_id,
    random_datetime,
    strictly_increasing,
)
from data_generator.ems import EmsIndex

DOCUMENT_FIELDS = (
    "document_id",
    "document_name",
    "document_type",
    "department_id",
    "owner_id",
    "created_date",
    "updated_date",
    "expiry_date",
    "document_status",
    "current_version",
    "file_format",
    "file_size_kb",
)
VERSION_FIELDS = (
    "version_id",
    "document_id",
    "version_number",
    "modified_by",
    "modified_date",
    "file_size_kb",
    "change_description",
)

DOCUMENT_ID_WIDTH = 6  # DOC000001
VERSION_ID_WIDTH = 7  # VER0000001

# Lifecycle statuses of section 18 and their share of clean documents.
DOCUMENT_STATUSES = ("DRAFT", "PENDING", "ACTIVE", "EXPIRED", "ARCHIVED")
STATUS_WEIGHTS = (0.05, 0.10, 0.65, 0.10, 0.10)
APPROVED_STATUSES = frozenset({"ACTIVE", "EXPIRED", "ARCHIVED"})

DOCUMENT_TYPES = {
    "POLICY_SCHEDULE": "Policy Schedule",
    "PROPOSAL_FORM": "Proposal Form",
    "ENDORSEMENT": "Policy Endorsement",
    "CLAIM_FORM": "Claim Form",
    "SURVEY_REPORT": "Survey Report",
    "UNDERWRITING_REPORT": "Underwriting Report",
    "KYC_RECORD": "KYC Record",
    "BROKER_AGREEMENT": "Broker Agreement",
    "REINSURANCE_TREATY": "Reinsurance Treaty",
    "COMPLIANCE_CERTIFICATE": "Compliance Certificate",
}
FILE_FORMATS = ("PDF", "DOCX", "XLSX", "TIFF")
FILE_FORMAT_WEIGHTS = (0.60, 0.20, 0.10, 0.10)
CHANGE_DESCRIPTIONS = (
    "Updated premium details",
    "Corrected insured address",
    "Added rider clause",
    "Revised terms after review",
    "Attached supporting schedule",
)

# Documents are created between three years and 120 days before the reference
# date. Versions fall in the first half of the remaining time, which leaves
# room for workflow events afterwards.
CREATED_DAYS_BEFORE = (1_095, 120)
FILE_SIZE_KB = (20, 20_000)


@dataclass(frozen=True)
class DocumentPlan:
    """Profile-wide allocation of statuses and version counts.

    Drawn once with NumPy so that totals are exact, for example exactly 2,500
    versions for 1,000 documents. Each document keeps at least one version.
    """

    statuses: np.ndarray  # index into DOCUMENT_STATUSES
    version_counts: np.ndarray
    version_offsets: np.ndarray  # versions before this document

    def __len__(self) -> int:
        return len(self.statuses)

    def status(self, index: int) -> str:
        return DOCUMENT_STATUSES[int(self.statuses[index])]


def plan_documents(
    document_count: int, version_count: int, rng: np.random.Generator
) -> DocumentPlan:
    if document_count < 1 or version_count < document_count:
        raise ValueError("Need at least one document and one version per document")
    statuses = rng.choice(len(DOCUMENT_STATUSES), size=document_count, p=STATUS_WEIGHTS)
    # One initial version per document first, then the remaining versions are
    # distributed across documents (section 13).
    extra = rng.multinomial(
        version_count - document_count, np.full(document_count, 1 / document_count)
    )
    version_counts = extra + 1
    offsets = np.concatenate(([0], np.cumsum(version_counts)[:-1]))
    return DocumentPlan(statuses, version_counts, offsets)


def document_id(index: int) -> str:
    """Identifier of the document at zero-based position ``index``."""
    return make_id("DOC", index + 1, DOCUMENT_ID_WIDTH)


def version_id(number: int) -> str:
    return make_id("VER", number, VERSION_ID_WIDTH)


def _expiry_date(
    rng: random.Random, status: str, created: date, reference_date: date
) -> date | None:
    if status == "ACTIVE":
        if rng.random() < 0.2:
            return None  # a document may never expire
        return reference_date + timedelta(days=rng.randint(30, 1_500))
    if status == "EXPIRED" or (status == "ARCHIVED" and rng.random() < 0.5):
        first = created + timedelta(days=1)
        last = reference_date - timedelta(days=1)
        return first + timedelta(days=rng.randint(0, (last - first).days))
    return None


def generate_document(
    index: int,
    plan: DocumentPlan,
    rng: random.Random,
    ems: EmsIndex,
    reference: datetime,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Generate one clean document and its chronological version history.

    ``updated_date`` is provisionally the latest version time; the generator
    moves it forward to the last workflow event (see wms.py).
    """
    status = plan.status(index)
    version_count = int(plan.version_counts[index])
    department_id = rng.choice(ems.department_ids)
    department_staff = ems.active_by_department[department_id]
    owner_id = rng.choice(department_staff)
    document_type = rng.choice(tuple(DOCUMENT_TYPES))

    created = random_datetime(
        rng,
        reference - timedelta(days=CREATED_DAYS_BEFORE[0]),
        reference - timedelta(days=CREATED_DAYS_BEFORE[1]),
    )
    versions_end = created + (reference - created) / 2
    times = [created] + strictly_increasing(
        [
            random_datetime(rng, created + ONE_MICROSECOND, versions_end)
            for _ in range(version_count - 1)
        ]
    )

    size = rng.randint(*FILE_SIZE_KB)
    first_version_number = int(plan.version_offsets[index]) + 1
    versions = []
    for number, modified in enumerate(times, start=1):
        if number > 1:
            size = max(0, int(size * rng.uniform(0.8, 1.3)))
        versions.append(
            {
                "version_id": version_id(first_version_number + number - 1),
                "document_id": document_id(index),
                "version_number": number,
                "modified_by": owner_id
                if number == 1
                else rng.choice(department_staff),
                "modified_date": modified,
                "file_size_kb": size,
                "change_description": (
                    "Initial version"
                    if number == 1
                    else (
                        None if rng.random() < 0.2 else rng.choice(CHANGE_DESCRIPTIONS)
                    )
                ),
            }
        )

    document = {
        "document_id": document_id(index),
        "document_name": (
            f"{DOCUMENT_TYPES[document_type]} "
            f"AIP-{created.year}-{rng.randint(100_000, 999_999)}"
        ),
        "document_type": document_type,
        "department_id": department_id,
        "owner_id": owner_id,
        "created_date": created,
        "updated_date": times[-1],
        "expiry_date": _expiry_date(rng, status, created.date(), reference.date()),
        "document_status": status,
        # Clean fixtures: the current version is the highest historical one, and
        # the document's size is the latest version's size.
        "current_version": version_count,
        "file_format": rng.choices(FILE_FORMATS, FILE_FORMAT_WEIGHTS)[0],
        "file_size_kb": size,
    }
    return document, versions
