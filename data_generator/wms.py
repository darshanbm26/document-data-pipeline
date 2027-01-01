"""WMS (Workflow Management System): document_activities.

Event model per document, in chronological order:

1. ``CREATED`` on version 1 at the document's creation time (no workflow).
2. Workflow attempts on the current version. Each attempt has its own
   workflow_id: ``SUBMITTED`` followed by ``APPROVED`` or ``REJECTED``.
   A rejected attempt is followed by a resubmission under a new workflow_id
   (sections 3 and 13). A PENDING document ends with an open submission,
   and a DRAFT document has no open or approved attempt.
3. ``VIEWED`` events on the current version (no workflow), interleaved with
   the workflow events, to reach the exact activity total.

Only version 1 and the current version are referenced. Middle versions carry
no events, so removing one to inject a version gap causes no second fault.
Nested ``details`` are kept as a nested object and are not flattened here.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import numpy as np

from data_generator.common import (
    ONE_MICROSECOND,
    make_id,
    random_datetime,
    strictly_increasing,
)
from data_generator.dms import APPROVED_STATUSES, DOCUMENT_STATUSES, DocumentPlan
from data_generator.ems import EmsIndex

ACTIVITY_FIELDS = (
    "activity_id",
    "document_id",
    "workflow_id",
    "version_number",
    "activity_type",
    "performed_by",
    "activity_timestamp",
    "details",
)
DETAIL_FIELDS = ("previous_status", "new_status", "comments")

ACTIVITY_ID_WIDTH = 7  # ACT0000001
WORKFLOW_ID_WIDTH = 7  # WF0000001

CREATED = "CREATED"
SUBMITTED = "SUBMITTED"
APPROVED = "APPROVED"
REJECTED = "REJECTED"
VIEWED = "VIEWED"
ACTIVITY_TYPES = (CREATED, SUBMITTED, APPROVED, REJECTED, VIEWED)
WORKFLOW_TYPES = frozenset({SUBMITTED, APPROVED, REJECTED})
DECISION_TYPES = frozenset({APPROVED, REJECTED})

# Status change recorded in details, per activity type.
STATUS_CHANGES = {
    CREATED: (None, "DRAFT"),
    SUBMITTED: ("DRAFT", "PENDING"),
    APPROVED: ("PENDING", "ACTIVE"),
    REJECTED: ("PENDING", "DRAFT"),
    VIEWED: (None, None),
}
REJECTION_COMMENTS = (
    "Missing authorised signature",
    "Incorrect policy reference",
    "Incomplete insured details",
)
FIXED_COMMENTS = {
    CREATED: "Document created",
    SUBMITTED: "Submitted for approval",
    APPROVED: "Approved for use",
    VIEWED: None,
}

# Share of documents with one rejected attempt before their final attempt.
REJECTION_RATE = 0.15


@dataclass(frozen=True)
class ActivityPlan:
    """Profile-wide allocation of workflow attempts and activity counts."""

    rejected: np.ndarray  # bool: one rejected attempt first
    view_counts: np.ndarray
    workflow_offsets: np.ndarray  # workflows before this document
    activity_counts: np.ndarray
    activity_offsets: np.ndarray  # activities before this document


def plan_activities(
    documents: DocumentPlan, activity_total: int, rng: np.random.Generator
) -> ActivityPlan:
    count = len(documents)
    statuses = np.array(DOCUMENT_STATUSES)[documents.statuses]
    approved = np.isin(statuses, list(APPROVED_STATUSES))
    pending = statuses == "PENDING"
    rejected = rng.random(count) < REJECTION_RATE

    workflow_counts = rejected.astype(np.int64) + (approved | pending)
    workflow_events = 2 * rejected + np.where(approved, 2, np.where(pending, 1, 0))
    base = 1 + workflow_events  # plus the CREATED event
    remaining = activity_total - int(base.sum())
    if remaining < 0:
        raise ValueError(
            f"document_activities must be at least {int(base.sum())} for this "
            "profile's documents and workflows"
        )
    view_counts = rng.multinomial(remaining, np.full(count, 1 / count))
    activity_counts = base + view_counts
    return ActivityPlan(
        rejected=rejected,
        view_counts=view_counts,
        workflow_offsets=np.concatenate(([0], np.cumsum(workflow_counts)[:-1])),
        activity_counts=activity_counts,
        activity_offsets=np.concatenate(([0], np.cumsum(activity_counts)[:-1])),
    )


def activity_id(number: int) -> str:
    return make_id("ACT", number, ACTIVITY_ID_WIDTH)


def workflow_id(number: int) -> str:
    return make_id("WF", number, WORKFLOW_ID_WIDTH)


def _approver(
    rng: random.Random, owner_id: str, department_id: str, ems: EmsIndex
) -> str:
    """The department head approves, unless the head owns the document."""
    head = ems.head_by_department[department_id]
    if head and head != owner_id:
        return head
    colleagues = [e for e in ems.active_by_department[department_id] if e != owner_id]
    if not colleagues:
        colleagues = [e for e in ems.active_employee_ids if e != owner_id]
    return rng.choice(colleagues)


def generate_activities(
    index: int,
    document: dict[str, Any],
    versions: list[dict[str, Any]],
    plan: ActivityPlan,
    rng: random.Random,
    ems: EmsIndex,
    reference: datetime,
) -> list[dict[str, Any]]:
    """Generate one document's activities in chronological order."""
    status = document["document_status"]
    owner_id = document["owner_id"]
    current_version = document["current_version"]
    approver = _approver(rng, owner_id, document["department_id"], ems)

    # Workflow attempts in logical order: submission always before decision.
    workflow_number = int(plan.workflow_offsets[index])
    sequence: list[tuple[str, int | None]] = []
    if plan.rejected[index]:
        workflow_number += 1
        sequence += [(SUBMITTED, workflow_number), (REJECTED, workflow_number)]
    if status in APPROVED_STATUSES or status == "PENDING":
        workflow_number += 1
        sequence.append((SUBMITTED, workflow_number))
        if status in APPROVED_STATUSES:
            sequence.append((APPROVED, workflow_number))
    for _ in range(int(plan.view_counts[index])):
        sequence.insert(rng.randint(0, len(sequence)), (VIEWED, None))

    last_version_time = versions[-1]["modified_date"]
    times = strictly_increasing(
        [
            random_datetime(rng, last_version_time + ONE_MICROSECOND, reference)
            for _ in sequence
        ]
    )

    events = [(CREATED, None, 1, owner_id, document["created_date"])]
    for (activity_type, number), timestamp in zip(sequence, times, strict=True):
        if activity_type == VIEWED:
            actor = rng.choice(ems.active_employee_ids)
        elif activity_type in DECISION_TYPES:
            actor = approver
        else:
            actor = owner_id
        events.append((activity_type, number, current_version, actor, timestamp))

    first_number = int(plan.activity_offsets[index]) + 1
    activities = []
    for offset, (activity_type, number, version, actor, timestamp) in enumerate(events):
        previous_status, new_status = STATUS_CHANGES[activity_type]
        comments = (
            rng.choice(REJECTION_COMMENTS)
            if activity_type == REJECTED
            else FIXED_COMMENTS[activity_type]
        )
        activities.append(
            {
                "activity_id": activity_id(first_number + offset),
                "document_id": document["document_id"],
                "workflow_id": workflow_id(number) if number is not None else None,
                "version_number": version,
                "activity_type": activity_type,
                "performed_by": actor,
                "activity_timestamp": timestamp,
                "details": {
                    "previous_status": previous_status,
                    "new_status": new_status,
                    "comments": comments,
                },
            }
        )
    return activities


def last_workflow_time(activities: list[dict[str, Any]]) -> datetime | None:
    """Time of the last status-changing workflow event, if any."""
    times = [
        a["activity_timestamp"]
        for a in activities
        if a["activity_type"] in WORKFLOW_TYPES
    ]
    return max(times) if times else None
