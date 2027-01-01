"""RMS (Records Management System): records, one registration per document.

The records file is the local source fixture that the future mock API (T4)
will serve. RMS owns archival and retention (architecture section 5).
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta
from typing import Any

from data_generator.common import (
    add_years,
    make_id,
    random_datetime,
)

RECORD_FIELDS = (
    "record_id",
    "document_id",
    "retention_years",
    "classification",
    "archive_status",
    "legal_hold",
    "retention_start_date",
    "retention_end_date",
    "last_updated",
)

RECORD_ID_WIDTH = 6  # REC000001

CLASSIFICATIONS = ("PUBLIC", "INTERNAL", "CONFIDENTIAL", "RESTRICTED")
CLASSIFICATION_WEIGHTS = (0.10, 0.50, 0.30, 0.10)
ARCHIVE_STATUSES = ("ACTIVE", "ARCHIVED")
RETENTION_YEARS = (3, 5, 7, 10)
LEGAL_HOLD_RATE = 0.05

# Compatible archive state for each DMS lifecycle status in the clean fixture.
# An expired document may be archived (section 20).
ARCHIVE_STATUS_BY_DOCUMENT_STATUS = {
    "DRAFT": "ACTIVE",
    "PENDING": "ACTIVE",
    "ACTIVE": "ACTIVE",
    "EXPIRED": "ARCHIVED",
    "ARCHIVED": "ARCHIVED",
}
REGISTRATION_WINDOW = timedelta(days=7)


def record_id(index: int) -> str:
    """Identifier of the record registered for the document at ``index``."""
    return make_id("REC", index + 1, RECORD_ID_WIDTH)


def generate_record(
    index: int, document: dict[str, Any], rng: random.Random, reference: datetime
) -> dict[str, Any]:
    """Register one document. Retention runs from the creation date."""
    created = document["created_date"]
    archive_status = ARCHIVE_STATUS_BY_DOCUMENT_STATUS[document["document_status"]]
    retention_years = rng.choice(RETENTION_YEARS)
    start = created.date()
    if archive_status == "ARCHIVED":
        # Archived at or after the document's last change, before the reference.
        last_updated = random_datetime(rng, document["updated_date"], reference)
    else:
        last_updated = random_datetime(
            rng, created, min(created + REGISTRATION_WINDOW, reference)
        )
    return {
        "record_id": record_id(index),
        "document_id": document["document_id"],
        "retention_years": retention_years,
        "classification": rng.choices(CLASSIFICATIONS, CLASSIFICATION_WEIGHTS)[0],
        "archive_status": archive_status,
        "legal_hold": rng.random() < LEGAL_HOLD_RATE,
        "retention_start_date": start,
        "retention_end_date": add_years(start, retention_years),
        "last_updated": last_updated,
    }
