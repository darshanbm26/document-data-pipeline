"""Gold dimensions, facts, summaries, upstream gates and a reference engine (T10).

A plain Python module beside ``05_gold.py``, following the T6 to T9 layout:
``gold_support.py`` holds everything that can be decided without Spark, and
``gold_spark.py`` builds the same tables with PySpark in Databricks.

What 05_gold does (architecture sections 6, 16 and 21)
------------------------------------------------------
It reads the Silver state of one batch, the T8 quality attempt and the T9
reconciliation attempt that authorize it, and builds the analytical model in
the Gold schema:

- Dimensions keyed by business ID with the latest descriptive fields
  (``dim_department``, ``dim_employee``, ``dim_document``) and ``dim_date``
  keyed by calendar date.
- Facts: ``fact_document_activity`` (one activity), ``fact_document_workflow``
  (one document and workflow attempt) and ``fact_document_snapshot`` (one
  document per reporting date, which keeps the department, owner and owner
  flag of that date).
- The six section 6 summaries, one row per reporting date and group.

Bronze, Silver, the quarantine and every audit table of T6 to T9 are only
read. Its own run log goes to ``<audit>.gold_runs``.

Upstream evidence (BLOCKING; nothing is built on unverified state)
------------------------------------------------------------------
- ``SILVER_RUN_EVIDENCE``: the namespace's latest Silver run is a COMPLETED
  run of this batch (T8's selection).
- ``QUALITY_GATE_EVIDENCE``: the namespace's latest quality attempt passed
  its gate for exactly that Silver run and this batch, profile and reporting
  date (T9's selection). No older attempt is used instead.
- ``RECONCILIATION_EVIDENCE``: the namespace's latest reconciliation attempt
  is COMPLETED, used exactly that Silver run and quality attempt, matches the
  batch, profile and reporting date, and its stored findings add up to its
  run log. A newer BLOCKED, FAILED or unfinished attempt is never hidden by an
  older completed one.
- ``SILVER_STATE``: the Silver tables read have the T7 layout and every
  current row belongs to this batch.

Warnings of the upstream steps (ownership, version gaps, findings) never
block: they are the business content of the reports.

Validation of the model (BLOCKING, except REFERENCES)
-----------------------------------------------------
Grain uniqueness of every table, one snapshot row per document with the
document, ownership and expiry summaries adding up to it, workflow totals
and non-negative durations, reconciliation totals equal to the T9 run log,
and received = accepted + duplicate + superseded + rejected per source.
``REFERENCES`` counts facts and dimensions that point to a missing
dimension row; those rows are kept (left joins only), never dropped.

Two engines
-----------
``build`` below computes every table from Python rows for local tests;
``gold_spark.build`` computes the same tables with DataFrame joins and
aggregations. In Databricks the notebook runs both on the synthetic
``probe_state`` and stops before writing if they differ.
"""

from __future__ import annotations

import calendar
import json
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any, Protocol

try:  # Databricks: the modules sit beside the notebook, as in T6 to T9.
    import bronze_support as bs
    import quality_support as qs
    import reconcile_support as rs
    import silver_support as ss
except ModuleNotFoundError:  # Local pytest imports the repository package.
    from notebooks import bronze_support as bs
    from notebooks import quality_support as qs
    from notebooks import reconcile_support as rs
    from notebooks import silver_support as ss

# ---------------------------------------------------------------------------
# Names, statuses and severities
# ---------------------------------------------------------------------------

GOLD_ROLE = "gold"
RUNS_TABLE = "gold_runs"
ALL = "ALL"

PASS, FAIL, SKIPPED = qs.PASS, qs.FAIL, qs.SKIPPED
WARN, NOT_EVALUATED = qs.WARN, qs.NOT_EVALUATED
BLOCKING, WARNING = qs.BLOCKING, qs.WARNING

# Attempt statuses in the run log (item ALL), and the status of a written table.
STARTED, COMPLETED, BLOCKED, FAILED = "STARTED", "COMPLETED", "BLOCKED", "FAILED"
WRITTEN = "WRITTEN"

ACTIVE = "ACTIVE"  # the lifecycle status of documents in use (section 9)

# Workflow outcomes (fact_document_workflow.workflow_status).
PENDING, APPROVED, REJECTED = "PENDING", "APPROVED", "REJECTED"
INVALID, AMBIGUOUS = "INVALID", "AMBIGUOUS"
WORKFLOW_STATUSES = (PENDING, APPROVED, REJECTED, INVALID, AMBIGUOUS)
WORKFLOW_TYPES = (rs.SUBMITTED, *rs.DECISIONS)

# Sequence issues (fact_document_workflow.sequence_issue).
MULTIPLE_DECISIONS = "MULTIPLE_DECISIONS"
DECISION_WITHOUT_SUBMISSION = "DECISION_WITHOUT_EARLIER_SUBMISSION"
REPEATED_SUBMISSION = "REPEATED_SUBMISSION"

# Section 6 expiry buckets, in report order, with inclusive day limits.
EXPIRED, NO_DATE, LATER = "EXPIRED", "NO_DATE", "LATER"
EXPIRY_LIMITS = (("0-7", 7), ("8-30", 30), ("31-60", 60), ("61-90", 90))
EXPIRY_BUCKETS = (EXPIRED, *(name for name, _ in EXPIRY_LIMITS), LATER, NO_DATE)

MICROS = 1_000_000


class GoldError(Exception):
    """A problem that stops 05_gold (before writing, or a failed write)."""


class GoldBlocked(GoldError):
    """Raised after the run log records a BLOCKED attempt."""


# ---------------------------------------------------------------------------
# Parameters: the Silver widgets plus a "gold" schema role
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class GoldParameters:
    """The 02_silver widgets (``silver``) and the mapped Gold schema."""

    silver: ss.SilverParameters
    gold_schema: str

    @property
    def run_id(self) -> str:
        return self.silver.run_id

    @property
    def batch_id(self) -> str:
        return self.silver.batch_id

    @property
    def profile(self) -> str:
        return self.silver.profile

    @property
    def mode(self) -> str:
        return self.silver.mode

    @property
    def datasets(self) -> tuple[str, ...]:
        return self.silver.datasets

    @property
    def reporting_date(self) -> date:
        return self.silver.reporting_date

    @property
    def namespace(self) -> str:
        """The Silver namespace read (as in T7 to T9)."""
        return self.silver.namespace

    @property
    def gold_namespace(self) -> str:
        s = self.silver
        return f"{s.catalog}.{self.gold_schema}.{s.table_prefix}"

    def gold_table(self, name: str) -> str:
        s = self.silver
        return bs.quote_name(s.catalog, self.gold_schema, s.table_prefix + name)

    @property
    def runs_table(self) -> str:
        s = self.silver
        return bs.quote_name(s.catalog, s.schemas["audit"], s.table_prefix + RUNS_TABLE)


def parse_parameters(
    raw: Mapping[str, str], new_run_id: Callable[[], str]
) -> tuple[GoldParameters | None, list[str]]:
    """The Silver widgets, plus ``schema_mapping.gold`` (required here).

    Gold gets its own schema so the demo and each full scenario can be kept
    in separate namespaces (``gold`` and ``gold_small``) beside their Silver
    namespaces, and so Gold tables never share a schema with other layers.
    """
    silver, errors = ss.parse_parameters(raw, new_run_id)
    try:
        mapping = json.loads(str(raw.get("schema_mapping", "") or ""))
    except ValueError:
        mapping = None
    gold = mapping.get(GOLD_ROLE) if isinstance(mapping, dict) else None
    if not isinstance(gold, str) or not bs.IDENTIFIER_PATTERN.fullmatch(gold):
        errors.append(
            "schema_mapping.gold must be a simple identifier, for example "
            '{"bronze": "bronze", "silver": "silver", "audit": "audit", '
            '"gold": "gold"}'
        )
    elif silver is not None and gold in silver.schemas.values():
        errors.append(
            "schema_mapping.gold must differ from the bronze, silver and audit "
            "schemas, so Gold tables never share a namespace with them"
        )
    if errors or silver is None:
        return None, errors
    return GoldParameters(silver, gold), []


# ---------------------------------------------------------------------------
# Rule catalogue (the run log)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Rule:
    code: str
    category: str
    severity: str
    description: str
    datasets: tuple[str, ...] = ()  # Silver datasets the rule needs


ACTIVITIES = ("document_activities",)

_RULES = (
    Rule(
        "SILVER_RUN_EVIDENCE",
        "EVIDENCE",
        BLOCKING,
        "The namespace's latest Silver run is a COMPLETED run of this batch",
    ),
    Rule(
        "QUALITY_GATE_EVIDENCE",
        "EVIDENCE",
        BLOCKING,
        "The latest quality attempt passed its gate for that Silver run",
    ),
    Rule(
        "RECONCILIATION_EVIDENCE",
        "EVIDENCE",
        BLOCKING,
        "The latest reconciliation attempt COMPLETED for that Silver run and "
        "quality attempt",
    ),
    Rule(
        "SILVER_STATE",
        "EVIDENCE",
        BLOCKING,
        "The Silver tables read have the T7 layout and hold only this batch",
    ),
    Rule(
        "KEYS_UNIQUE",
        "VALIDATION",
        BLOCKING,
        "Every dimension, fact and summary is unique at its grain",
    ),
    Rule(
        "SNAPSHOT_TOTALS",
        "VALIDATION",
        BLOCKING,
        "One snapshot row per document; document, ownership and expiry "
        "summaries add up to the snapshot",
    ),
    Rule(
        "WORKFLOW_TOTALS",
        "VALIDATION",
        BLOCKING,
        "Workflow summaries add up to the workflow fact; no negative duration",
        ACTIVITIES,
    ),
    Rule(
        "RECONCILIATION_TOTALS",
        "VALIDATION",
        BLOCKING,
        "Findings per rule equal the reconciliation run log; none repeated",
    ),
    Rule(
        "ROW_ACCOUNTING",
        "VALIDATION",
        BLOCKING,
        "received = accepted + duplicate + superseded + rejected per source",
    ),
    Rule(
        "REFERENCES",
        "VALIDATION",
        WARNING,
        "References to missing dimension rows (kept and counted, never dropped)",
    ),
)
RULES: dict[str, Rule] = {rule.code: rule for rule in _RULES}
PRECONDITIONS = tuple(r.code for r in _RULES if r.category == "EVIDENCE")
VALIDATIONS = tuple(r.code for r in _RULES if r.category == "VALIDATION")


# ---------------------------------------------------------------------------
# Gold tables: layouts, grains and write scopes
# ---------------------------------------------------------------------------

LINEAGE: tuple[tuple[str, str], ...] = (
    ("batch_id", "string"),
    ("gold_run_id", "string"),
)
RUN_ID_COLUMN = "gold_run_id"

# How a table is written (gold_spark.SparkGoldStore.write):
UPSERT = "UPSERT"  # MERGE by key; changed rows updated, new rows inserted
DATED = "DATED"  # as UPSERT, and groups of this reporting date that vanished removed
INSERT_ONLY = "INSERT_ONLY"  # calendar rows never change once stored


@dataclass(frozen=True)
class Table:
    name: str
    kind: str  # DIMENSION, FACT or SUMMARY
    grain: str
    columns: tuple[tuple[str, str], ...]
    key: tuple[str, ...]
    write: str
    datasets: tuple[str, ...] = ("documents",)  # Silver datasets required

    @property
    def names(self) -> list[str]:
        return [name for name, _ in self.columns]


def _t(*columns: tuple[str, str], lineage: bool = True) -> tuple[tuple[str, str], ...]:
    return (*columns, *(LINEAGE if lineage else LINEAGE[1:]))


_REPORTING = ("reporting_date", "date")
_TABLES = (
    Table(
        "dim_department",
        "DIMENSION",
        "one department per department_id (latest descriptive fields)",
        _t(
            ("department_id", "string"),
            ("department_name", "string"),
            ("business_unit", "string"),
            ("department_head_id", "string"),
            ("department_head_name", "string"),
            ("location", "string"),
            ("department_status", "string"),
            ("created_date", "date"),
            ("last_updated", "timestamp"),
        ),
        ("department_id",),
        UPSERT,
        ("departments", "employees"),
    ),
    Table(
        "dim_employee",
        "DIMENSION",
        "one employee per employee_id (latest descriptive fields)",
        _t(
            ("employee_id", "string"),
            ("employee_name", "string"),
            ("department_id", "string"),
            ("designation", "string"),
            ("location", "string"),
            ("employment_status", "string"),
            ("is_active", "boolean"),
            ("joining_date", "date"),
            ("exit_date", "date"),
            ("last_updated", "timestamp"),
        ),
        ("employee_id",),
        UPSERT,
        ("employees",),
    ),
    Table(
        "dim_document",
        "DIMENSION",
        "one document per document_id (latest descriptive fields)",
        _t(
            ("document_id", "string"),
            ("document_name", "string"),
            ("document_type", "string"),
            ("department_id", "string"),
            ("owner_id", "string"),
            ("owner_flag", "string"),
            ("document_status", "string"),
            ("created_date", "timestamp"),
            ("updated_date", "timestamp"),
            ("expiry_date", "date"),
            ("current_version", "int"),
            ("file_format", "string"),
            ("file_size_kb", "bigint"),
        ),
        ("document_id",),
        UPSERT,
    ),
    Table(
        "dim_date",
        "DIMENSION",
        "one calendar date; whole years from the earliest to the latest date used",
        _t(
            ("calendar_date", "date"),
            ("year", "int"),
            ("quarter", "int"),
            ("month", "int"),
            ("month_name", "string"),
            ("day_of_month", "int"),
            ("day_of_week", "int"),
            ("day_name", "string"),
            ("iso_week", "int"),
            ("is_weekend", "boolean"),
            ("year_month", "string"),
            lineage=False,
        ),
        ("calendar_date",),
        INSERT_ONLY,
    ),
    Table(
        "fact_document_activity",
        "FACT",
        "one accepted Silver activity per activity_id",
        _t(
            ("activity_id", "string"),
            ("document_id", "string"),
            ("workflow_id", "string"),
            ("version_number", "int"),
            ("activity_type", "string"),
            ("performed_by", "string"),
            ("activity_timestamp", "timestamp"),
            ("activity_date", "date"),
            ("previous_status", "string"),
            ("new_status", "string"),
            ("comments", "string"),
            ("document_known", "boolean"),
            ("actor_known", "boolean"),
        ),
        ("activity_id",),
        UPSERT,
        ("documents", "employees", "document_activities"),
    ),
    Table(
        "fact_document_workflow",
        "FACT",
        "one workflow attempt per document_id and workflow_id",
        _t(
            ("document_id", "string"),
            ("workflow_id", "string"),
            ("department_id", "string"),
            ("workflow_status", "string"),
            ("sequence_issue", "string"),
            ("submission_count", "int"),
            ("decision_count", "int"),
            ("submitted_utc", "timestamp"),
            ("submitted_date", "date"),
            ("submitted_by", "string"),
            ("decision_type", "string"),
            ("decision_utc", "timestamp"),
            ("decision_date", "date"),
            ("decided_by", "string"),
            ("elapsed_seconds", "double"),
            ("document_known", "boolean"),
        ),
        ("document_id", "workflow_id"),
        UPSERT,
        ("documents", "document_activities"),
    ),
    Table(
        "fact_document_snapshot",
        "FACT",
        "one document per reporting_date and document_id",
        _t(
            _REPORTING,
            ("document_id", "string"),
            ("department_id", "string"),
            ("owner_id", "string"),
            ("owner_flag", "string"),
            ("document_status", "string"),
            ("is_active", "boolean"),
            ("is_active_ownership_exception", "boolean"),
            ("expiry_date", "date"),
            ("days_to_expiry", "int"),
            ("expiry_bucket", "string"),
            ("current_version", "int"),
            ("version_count", "bigint"),
            ("max_version_number", "int"),
            ("activity_count", "bigint"),
            ("workflow_count", "bigint"),
            ("pending_workflow_count", "bigint"),
            ("reconciliation_issue_count", "bigint"),
        ),
        ("reporting_date", "document_id"),
        DATED,
    ),
    Table(
        "document_summary",
        "SUMMARY",
        "one row per reporting_date, department_id and document_status",
        _t(
            _REPORTING,
            ("department_id", "string"),
            ("document_status", "string"),
            ("department_name", "string"),
            ("document_count", "bigint"),
        ),
        ("reporting_date", "department_id", "document_status"),
        DATED,
        ("departments", "documents"),
    ),
    Table(
        "ownership_summary",
        "SUMMARY",
        "one row per reporting_date, department_id and owner_flag",
        _t(
            _REPORTING,
            ("department_id", "string"),
            ("owner_flag", "string"),
            ("department_name", "string"),
            ("document_count", "bigint"),
            ("active_document_count", "bigint"),
        ),
        ("reporting_date", "department_id", "owner_flag"),
        DATED,
        ("departments", "documents"),
    ),
    Table(
        "expiry_summary",
        "SUMMARY",
        "one row per reporting_date and expiry_bucket (all seven buckets)",
        _t(
            _REPORTING,
            ("expiry_bucket", "string"),
            ("bucket_order", "int"),
            ("document_count", "bigint"),
            ("active_document_count", "bigint"),
        ),
        ("reporting_date", "expiry_bucket"),
        DATED,
    ),
    Table(
        "reconciliation_summary",
        "SUMMARY",
        "one row per reporting_date and reconciliation rule",
        _t(
            _REPORTING,
            ("rule_code", "string"),
            ("category", "string"),
            ("severity", "string"),
            ("rule_status", "string"),
            ("evaluated", "bigint"),
            ("finding_count", "bigint"),
            ("affected_documents", "bigint"),
            ("reconciliation_run_id", "string"),
        ),
        ("reporting_date", "rule_code"),
        DATED,
        (),
    ),
    Table(
        "workflow_summary",
        "SUMMARY",
        "one row per reporting_date and department_id of the workflow's document",
        _t(
            _REPORTING,
            ("department_id", "string"),
            ("department_name", "string"),
            ("workflow_attempts", "bigint"),
            ("pending_attempts", "bigint"),
            ("approved_attempts", "bigint"),
            ("rejected_attempts", "bigint"),
            ("invalid_attempts", "bigint"),
            ("ambiguous_attempts", "bigint"),
            ("mean_approval_seconds", "double"),
        ),
        ("reporting_date", "department_id"),
        DATED,
        ("departments", "documents", "document_activities"),
    ),
    Table(
        "data_quality_summary",
        "SUMMARY",
        "one row per reporting_date and source dataset",
        _t(
            _REPORTING,
            ("dataset", "string"),
            ("source_system", "string"),
            ("received", "bigint"),
            ("accepted", "bigint"),
            ("duplicate", "bigint"),
            ("superseded", "bigint"),
            ("rejected", "bigint"),
            ("warning_rows", "bigint"),
            ("is_balanced", "boolean"),
            ("rejection_rate", "double"),
            ("quality_warning_rules", "bigint"),
            ("silver_run_id", "string"),
            ("quality_run_id", "string"),
        ),
        ("reporting_date", "dataset"),
        DATED,
        (),
    ),
)
TABLES: dict[str, Table] = {t.name: t for t in _TABLES}
# Built by both engines; the others are built by shared Python code.
ENGINE_TABLES = tuple(
    n
    for n in TABLES
    if n not in ("dim_date", "reconciliation_summary", "data_quality_summary")
)


def active_tables(datasets: Iterable[str]) -> tuple[str, ...]:
    """Tables whose Silver datasets are all delivered in the profile's mode.

    The demo delivers no activities, so the activity and workflow facts and
    the workflow summary are skipped (recorded SKIPPED), never built empty.
    """
    present = set(datasets)
    return tuple(n for n, t in TABLES.items() if set(t.datasets) <= present)


def active_rules(datasets: Iterable[str]) -> tuple[str, ...]:
    present = set(datasets)
    return tuple(c for c, r in RULES.items() if set(r.datasets) <= present)


# Silver datasets Gold reads. Records are compared with documents by T9;
# Gold reads T9's findings instead, so no RMS value is reinterpreted here.
GOLD_INPUTS = (
    "departments",
    "employees",
    "documents",
    "document_versions",
    "document_activities",
)


def silver_inputs(datasets: Iterable[str]) -> tuple[str, ...]:
    """The Gold inputs delivered in the profile's mode, in dependency order."""
    present = set(datasets)
    return tuple(d for d in GOLD_INPUTS if d in present)


RUN_COLUMNS: tuple[tuple[str, str], ...] = (
    ("run_id", "string"),
    ("silver_run_id", "string"),
    ("quality_run_id", "string"),
    ("reconciliation_run_id", "string"),
    ("batch_id", "string"),
    ("profile", "string"),
    ("variant", "string"),
    ("mode", "string"),
    ("silver_namespace", "string"),
    ("gold_namespace", "string"),
    ("reporting_date", "date"),
    ("item", "string"),  # ALL, a rule code or a Gold table name
    ("category", "string"),
    ("severity", "string"),
    ("status", "string"),
    ("rows", "bigint"),
    ("inserted", "bigint"),
    ("updated", "bigint"),
    ("deleted", "bigint"),
    ("detail", "string"),
    ("event_utc", "timestamp"),
)
RUN_KEY = ("run_id", "item", "status")

# Columns read from the T8 and T9 audit tables (their contracts).
QUALITY_FIELDS = (*rs.QUALITY_FIELDS, "dataset")
RECONCILE_FIELDS = (
    "run_id",
    "silver_run_id",
    "quality_run_id",
    "batch_id",
    "profile",
    "variant",
    "mode",
    "reporting_date",
    "rule_code",
    "category",
    "severity",
    "status",
    "evaluated",
    "issues",
    "event_utc",
)
FINDING_FIELDS = ("document_id", "rule_code")


# ---------------------------------------------------------------------------
# Shared business rules (both engines)
# ---------------------------------------------------------------------------


def expiry_bucket(days: int | None) -> str:
    """Calendar days from the reporting date to expiry (section 6 buckets)."""
    if days is None:
        return NO_DATE
    if days < 0:
        return EXPIRED
    for name, limit in EXPIRY_LIMITS:
        if days <= limit:
            return name
    return LATER


def days_to_expiry(expiry: date | None, reporting_date: date) -> int | None:
    return None if expiry is None else (expiry - reporting_date).days


def micros_between(start: datetime, end: datetime) -> int:
    """Exact microseconds; Spark uses unix_micros(end) - unix_micros(start)."""
    delta = end - start
    return (delta.days * 86_400 + delta.seconds) * MICROS + delta.microseconds


def classify_workflow(events: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """One workflow attempt from its SUBMITTED, APPROVED and REJECTED events.

    Events are ordered by (activity_timestamp, activity_id), so equal times
    order deterministically. A resubmission has its own workflow ID (section
    3) and is its own attempt; attempts are never merged.

    - INVALID: a decision without an earlier submission, or a second decision
      (exactly the decisions T9 reports as INVALID_SEQUENCE).
    - PENDING: submitted, no decision yet (repeated submissions included).
    - AMBIGUOUS: one decision but several submissions in one workflow: the
      submission the decision answers cannot be told, so no duration.
    - APPROVED or REJECTED: one submission followed by one decision.

    ``elapsed`` (microseconds) exists only for APPROVED and REJECTED, so it is
    never negative and never invented for incomplete or invalid attempts.
    """
    ordered = sorted(events, key=lambda e: (e["activity_timestamp"], e["activity_id"]))
    submissions = [e for e in ordered if e["activity_type"] == rs.SUBMITTED]
    decisions = [e for e in ordered if e["activity_type"] in rs.DECISIONS]
    first_s = submissions[0] if submissions else None
    first_d = decisions[0] if decisions else None

    def order(e: Mapping[str, Any]) -> tuple:
        return e["activity_timestamp"], e["activity_id"]

    issue = None
    if len(decisions) > 1:
        issue = MULTIPLE_DECISIONS
    elif first_d is not None and (first_s is None or order(first_d) < order(first_s)):
        issue = DECISION_WITHOUT_SUBMISSION
    elif first_d is not None and len(submissions) > 1:
        issue = REPEATED_SUBMISSION
    if issue in (MULTIPLE_DECISIONS, DECISION_WITHOUT_SUBMISSION):
        status = INVALID
    elif issue == REPEATED_SUBMISSION:
        status = AMBIGUOUS
    elif first_d is None:
        status = PENDING
    else:
        status = first_d["activity_type"]
    elapsed = None
    if status in (APPROVED, REJECTED):
        assert first_s is not None and first_d is not None
        elapsed = micros_between(
            first_s["activity_timestamp"], first_d["activity_timestamp"]
        )
    return {
        "workflow_status": status,
        "sequence_issue": issue,
        "submission_count": len(submissions),
        "decision_count": len(decisions),
        "first_submission": first_s,
        "first_decision": first_d,
        "elapsed_micros": elapsed,
    }


def mean_seconds(total_micros: int, count: int) -> float | None:
    """Mean duration in seconds, from exact integer microseconds."""
    return None if count == 0 else total_micros / count / MICROS


# ---------------------------------------------------------------------------
# Context and model (what both engines produce)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class GoldContext:
    """Everything a build needs besides the Silver rows and the findings."""

    reporting_date: date
    batch_id: str
    run_id: str
    datasets: tuple[str, ...]
    silver_run_id: str | None = None
    silver_events: tuple[dict[str, Any], ...] = ()  # the Silver run's dataset events
    quality_run_id: str | None = None
    quality_rows: tuple[dict[str, Any], ...] = ()  # the quality attempt's rows
    reconciliation_run_id: str | None = None
    reconciliation_rules: tuple[dict[str, Any], ...] = ()  # finding rule rows

    @property
    def reconciliation_evaluated(self) -> bool:
        """False in demo mode, where T9 skips every comparison."""
        return any(r["status"] in (PASS, WARN) for r in self.reconciliation_rules)

    @property
    def tables(self) -> tuple[str, ...]:
        return active_tables(self.datasets)


@dataclass
class GoldModel:
    """Built tables (rows, or DataFrames in Spark) and their measurements."""

    frames: dict[str, Any] = field(default_factory=dict)
    metrics: dict[str, int] = field(default_factory=dict)
    rule_counts: dict[str, tuple[int, int]] = field(default_factory=dict)
    bounds: tuple[date, date] | None = None  # dim_date coverage


DATE_COLUMNS: dict[str, tuple[str, ...]] = {
    "departments": ("created_date",),
    "employees": ("joining_date", "exit_date"),
    "documents": ("created_date", "updated_date", "expiry_date"),
    "document_versions": ("modified_date",),
    "document_activities": ("activity_timestamp",),
}


def as_date(value: date | datetime) -> date:
    return ss.to_utc_date(value) if isinstance(value, datetime) else value


def date_bounds(
    values: Iterable[date | None], reporting_date: date
) -> tuple[date, date]:
    """Whole calendar years from the earliest to the latest date used."""
    found = [v for v in values if v is not None] + [reporting_date]
    return date(min(found).year, 1, 1), date(max(found).year, 12, 31)


def dim_date_rows(bounds: tuple[date, date], run_id: str) -> list[dict[str, Any]]:
    first, last = bounds
    rows = []
    day = first
    while day <= last:
        iso = day.isocalendar()
        rows.append(
            {
                "calendar_date": day,
                "year": day.year,
                "quarter": (day.month - 1) // 3 + 1,
                "month": day.month,
                "month_name": calendar.month_name[day.month],
                "day_of_month": day.day,
                "day_of_week": iso.weekday,  # ISO: Monday 1 to Sunday 7
                "day_name": calendar.day_name[day.weekday()],
                "iso_week": iso.week,
                "is_weekend": iso.weekday >= 6,
                "year_month": f"{day.year:04d}-{day.month:02d}",
                RUN_ID_COLUMN: run_id,
            }
        )
        day += timedelta(days=1)
    return rows


def reconciliation_summary_rows(
    context: GoldContext, rule_counts: Mapping[str, tuple[int, int]]
) -> list[dict[str, Any]]:
    """One row per T9 finding rule of the selected attempt only.

    Counts come from that attempt's findings (distinct documents per rule),
    never from the whole history, and without a join to documents, so an
    RMS-only orphan (MISSING_DMS) is counted. A rule T9 skipped (demo mode)
    keeps NULL counts: not evaluated is not the same as zero findings.
    """
    rows = []
    for rule in sorted(context.reconciliation_rules, key=lambda r: r["rule_code"]):
        evaluated = rule["status"] in (PASS, WARN)
        findings, documents = rule_counts.get(rule["rule_code"], (0, 0))
        rows.append(
            {
                "reporting_date": context.reporting_date,
                "rule_code": rule["rule_code"],
                "category": rule["category"],
                "severity": rule["severity"],
                "rule_status": rule["status"],
                "evaluated": rule["evaluated"] if evaluated else None,
                "finding_count": findings if evaluated else None,
                "affected_documents": documents if evaluated else None,
                "reconciliation_run_id": context.reconciliation_run_id,
                "batch_id": context.batch_id,
                RUN_ID_COLUMN: context.run_id,
            }
        )
    return rows


ACCOUNTED = ("accepted", "duplicate", "superseded", "rejected")


def data_quality_summary_rows(context: GoldContext) -> list[dict[str, Any]]:
    """Row accounting of the selected Silver run, one row per dataset.

    Only that run's COMPLETED dataset events are used, so repeated runs are
    never summed. Warning rows stay inside ``accepted`` (section 6).
    """
    warnings = Counter(
        r["dataset"] for r in context.quality_rows if r["status"] == WARN
    )
    events = {e["dataset"]: e for e in context.silver_events}
    rows = []
    for dataset in context.datasets:
        e = events.get(dataset)
        if e is None:
            continue
        counts = {n: e[n] for n in ACCOUNTED}
        received = e["received"]
        rows.append(
            {
                "reporting_date": context.reporting_date,
                "dataset": dataset,
                "source_system": bs.DATASETS[dataset].source_system,
                "received": received,
                **counts,
                "warning_rows": e["warning_rows"],
                "is_balanced": sum(counts.values()) == received,
                "rejection_rate": counts["rejected"] / received if received else None,
                "quality_warning_rules": warnings.get(dataset, 0),
                "silver_run_id": context.silver_run_id,
                "quality_run_id": context.quality_run_id,
                "batch_id": context.batch_id,
                RUN_ID_COLUMN: context.run_id,
            }
        )
    return rows


def add_shared_tables(model: GoldModel, context: GoldContext) -> None:
    """dim_date and the two summaries built from audit evidence, in Python.

    Both engines call this with their own bounds and rule counts, so the
    parity check also covers those inputs.
    """
    assert model.bounds is not None
    model.frames["dim_date"] = dim_date_rows(model.bounds, context.run_id)
    model.frames["reconciliation_summary"] = reconciliation_summary_rows(
        context, model.rule_counts
    )
    model.frames["data_quality_summary"] = data_quality_summary_rows(context)
    for name in ("dim_date", "reconciliation_summary", "data_quality_summary"):
        rows = model.frames[name]
        model.metrics[f"rows.{name}"] = len(rows)
        model.metrics[f"duplicates.{name}"] = duplicate_rows(rows, TABLES[name].key)


def duplicate_rows(rows: Sequence[Mapping[str, Any]], key: Sequence[str]) -> int:
    """Rows sharing their grain key with another row (NULL is a value here)."""
    counts = Counter(tuple(r[k] for k in key) for r in rows)
    return sum(n for n in counts.values() if n > 1)


# ---------------------------------------------------------------------------
# Reference engine
# ---------------------------------------------------------------------------


def _lookup(rows: Iterable[Mapping[str, Any]], key: str, name: str) -> dict:
    """key -> smallest non-NULL value (Spark: groupBy(key).agg(min(name)))."""
    values: dict[Any, list] = {}
    for r in rows:
        if r[key] is not None:
            found = values.setdefault(r[key], [])
            if r[name] is not None:
                found.append(r[name])
    return {k: (min(v) if v else None) for k, v in values.items()}


def _pick(row: Mapping[str, Any], names: Iterable[str]) -> dict[str, Any]:
    return {n: row[n] for n in names}


def build(
    tables: Mapping[str, Sequence[Mapping[str, Any]]],
    findings: Sequence[Mapping[str, Any]],
    context: GoldContext,
) -> GoldModel:
    """Reference engine: every Gold table of the context's mode, in Python.

    ``tables`` are the Silver tables Gold reads; ``findings`` the
    (document_id, rule_code) rows of the selected reconciliation attempt.
    Child datasets (versions, activities, workflows, findings) are aggregated
    per document before they meet the document rows, so no document is
    counted twice.
    """
    model = GoldModel()
    active = context.tables
    run, rd, batch = context.run_id, context.reporting_date, context.batch_id
    departments, employees = tables["departments"], tables["employees"]
    documents = tables["documents"]
    versions = tables.get("document_versions")
    activities = tables.get("document_activities")

    employee_name = _lookup(employees, "employee_id", "employee_name")
    department_name = _lookup(departments, "department_id", "department_name")
    document_department = _lookup(documents, "document_id", "department_id")
    employee_ids, department_ids = set(employee_name), set(department_name)
    document_ids = set(document_department)
    frames: dict[str, list[dict[str, Any]]] = {}

    def lineage(row: Mapping[str, Any]) -> dict[str, Any]:
        return {"batch_id": row["batch_id"], RUN_ID_COLUMN: run}

    frames["dim_department"] = [
        {
            **_pick(d, ("department_id", "department_name", "business_unit")),
            "department_head_id": d["department_head_id"],
            "department_head_name": employee_name.get(d["department_head_id"]),
            **_pick(d, ("location", "department_status", "created_date")),
            "last_updated": d["last_updated"],
            **lineage(d),
        }
        for d in departments
    ]
    frames["dim_employee"] = [
        {
            **_pick(e, TABLES["dim_employee"].names[:6]),
            "is_active": e["employment_status"] == ACTIVE,
            **_pick(e, ("joining_date", "exit_date", "last_updated")),
            **lineage(e),
        }
        for e in employees
    ]
    doc_names = [n for n in TABLES["dim_document"].names if n not in dict(LINEAGE)]
    frames["dim_document"] = [{**_pick(d, doc_names), **lineage(d)} for d in documents]

    workflows: list[dict[str, Any]] = []
    if activities is not None:
        frames["fact_document_activity"] = [
            {
                **_pick(a, ("activity_id", "document_id", "workflow_id")),
                **_pick(a, ("version_number", "activity_type", "performed_by")),
                "activity_timestamp": a["activity_timestamp"],
                "activity_date": as_date(a["activity_timestamp"]),
                **_pick(a, ("previous_status", "new_status", "comments")),
                "document_known": a["document_id"] in document_ids,
                "actor_known": a["performed_by"] in employee_ids,
                **lineage(a),
            }
            for a in activities
        ]
        groups: dict[tuple, list[Mapping[str, Any]]] = defaultdict(list)
        for a in activities:
            if a["workflow_id"] is not None and a["activity_type"] in WORKFLOW_TYPES:
                groups[a["document_id"], a["workflow_id"]].append(a)
        for (document_id, workflow_id), events in groups.items():
            w = classify_workflow(events)
            s, d = w["first_submission"], w["first_decision"]
            workflows.append(
                {
                    "document_id": document_id,
                    "workflow_id": workflow_id,
                    "department_id": document_department.get(document_id),
                    **_pick(w, ("workflow_status", "sequence_issue")),
                    **_pick(w, ("submission_count", "decision_count")),
                    "submitted_utc": s["activity_timestamp"] if s else None,
                    "submitted_date": as_date(s["activity_timestamp"]) if s else None,
                    "submitted_by": s["performed_by"] if s else None,
                    "decision_type": d["activity_type"] if d else None,
                    "decision_utc": d["activity_timestamp"] if d else None,
                    "decision_date": as_date(d["activity_timestamp"]) if d else None,
                    "decided_by": d["performed_by"] if d else None,
                    "elapsed_seconds": (
                        None
                        if w["elapsed_micros"] is None
                        else w["elapsed_micros"] / MICROS
                    ),
                    "document_known": document_id in document_ids,
                    "batch_id": min(e["batch_id"] for e in events),
                    RUN_ID_COLUMN: run,
                    "_micros": w["elapsed_micros"],
                }
            )
        frames["fact_document_workflow"] = workflows

    # Child datasets aggregated per document before the snapshot (no fan-out).
    version_count: Counter = Counter()
    highest: dict[str, int] = {}
    for v in versions or ():
        if v["document_id"] is None:
            continue
        version_count[v["document_id"]] += 1
        if v["version_number"] is not None:
            number = v["version_number"]
            highest[v["document_id"]] = max(
                number, highest.get(v["document_id"], number)
            )
    activity_count = Counter(a["document_id"] for a in activities or ())
    workflow_count = Counter(w["document_id"] for w in workflows)
    pending_count = Counter(
        w["document_id"] for w in workflows if w["workflow_status"] == PENDING
    )
    issue_count = Counter(f["document_id"] for f in findings)
    has_versions, has_activities = versions is not None, activities is not None
    judged = context.reconciliation_evaluated

    snapshot = []
    for d in documents:
        document_id = d["document_id"]
        days = days_to_expiry(d["expiry_date"], rd)
        active_doc = d["document_status"] == ACTIVE
        snapshot.append(
            {
                "reporting_date": rd,
                **_pick(d, ("document_id", "department_id", "owner_id", "owner_flag")),
                "document_status": d["document_status"],
                "is_active": active_doc,
                "is_active_ownership_exception": active_doc
                and d["owner_flag"] is not None
                and d["owner_flag"] != ss.VALID,
                "expiry_date": d["expiry_date"],
                "days_to_expiry": days,
                "expiry_bucket": expiry_bucket(days),
                "current_version": d["current_version"],
                "version_count": version_count[document_id] if has_versions else None,
                "max_version_number": highest.get(document_id),
                "activity_count": (
                    activity_count[document_id] if has_activities else None
                ),
                "workflow_count": workflow_count[document_id]
                if has_activities
                else None,
                "pending_workflow_count": (
                    pending_count[document_id] if has_activities else None
                ),
                "reconciliation_issue_count": issue_count[document_id]
                if judged
                else None,
                **lineage(d),
            }
        )
    frames["fact_document_snapshot"] = snapshot

    summary = {"reporting_date": rd}
    tail = {"batch_id": batch, RUN_ID_COLUMN: run}
    by_status = Counter((s["department_id"], s["document_status"]) for s in snapshot)
    frames["document_summary"] = [
        {
            **summary,
            "department_id": dep,
            "document_status": status,
            "department_name": department_name.get(dep),
            "document_count": n,
            **tail,
        }
        for (dep, status), n in by_status.items()
    ]
    by_owner = Counter((s["department_id"], s["owner_flag"]) for s in snapshot)
    active_owner = Counter(
        (s["department_id"], s["owner_flag"]) for s in snapshot if s["is_active"]
    )
    frames["ownership_summary"] = [
        {
            **summary,
            "department_id": dep,
            "owner_flag": flag,
            "department_name": department_name.get(dep),
            "document_count": n,
            "active_document_count": active_owner[dep, flag],
            **tail,
        }
        for (dep, flag), n in by_owner.items()
    ]
    by_bucket = Counter(s["expiry_bucket"] for s in snapshot)
    active_bucket = Counter(s["expiry_bucket"] for s in snapshot if s["is_active"])
    frames["expiry_summary"] = [
        {
            **summary,
            "expiry_bucket": bucket,
            "bucket_order": order,
            "document_count": by_bucket[bucket],
            "active_document_count": active_bucket[bucket],
            **tail,
        }
        for order, bucket in enumerate(EXPIRY_BUCKETS, start=1)
    ]
    if activities is not None:
        per_department: dict[Any, list[dict[str, Any]]] = defaultdict(list)
        for w in workflows:
            per_department[w["department_id"]].append(w)
        rows = []
        for dep, attempts in per_department.items():
            status = Counter(w["workflow_status"] for w in attempts)
            approved = [
                w["_micros"] for w in attempts if w["workflow_status"] == APPROVED
            ]
            rows.append(
                {
                    **summary,
                    "department_id": dep,
                    "department_name": department_name.get(dep),
                    "workflow_attempts": len(attempts),
                    **{f"{s.lower()}_attempts": status[s] for s in WORKFLOW_STATUSES},
                    "mean_approval_seconds": mean_seconds(sum(approved), len(approved)),
                    **tail,
                }
            )
        frames["workflow_summary"] = rows
        for w in workflows:
            del w["_micros"]

    model.frames = {n: frames[n] for n in active if n in frames}
    _metrics(model, tables, findings, context, employee_ids, department_ids)
    counts: dict[str, list] = defaultdict(list)
    for f in findings:
        counts[f["rule_code"]].append(f["document_id"])
    model.rule_counts = {
        rule: (len(ids), len({i for i in ids if i is not None}))
        for rule, ids in counts.items()
    }
    model.bounds = date_bounds(
        (
            as_date(row[c])
            for dataset, names in DATE_COLUMNS.items()
            for row in tables.get(dataset, ())
            for c in names
            if row[c] is not None
        ),
        rd,
    )
    add_shared_tables(model, context)
    return model


def _metrics(model, tables, findings, context, employee_ids, department_ids) -> None:
    m = model.metrics
    f = model.frames
    for dataset in silver_inputs(context.datasets):
        m[f"foreign.{dataset}"] = sum(
            1 for r in tables[dataset] if r["batch_id"] != context.batch_id
        )
    for name, rows in f.items():
        m[f"rows.{name}"] = len(rows)
        m[f"duplicates.{name}"] = duplicate_rows(rows, TABLES[name].key)
    snapshot = f["fact_document_snapshot"]
    m["snapshot.active"] = sum(1 for s in snapshot if s["is_active"])
    for name in ("document_summary", "ownership_summary", "expiry_summary"):
        m[f"totals.{name}"] = sum(r["document_count"] for r in f[name])
    for name in ("ownership_summary", "expiry_summary"):
        m[f"active.{name}"] = sum(r["active_document_count"] for r in f[name])

    def missing(rows, name, known) -> int:
        return sum(1 for r in rows if r[name] is not None and r[name] not in known)

    m["refs.document_department"] = missing(
        f["dim_document"], "department_id", department_ids
    )
    m["refs.document_owner"] = missing(f["dim_document"], "owner_id", employee_ids)
    m["refs.employee_department"] = missing(
        f["dim_employee"], "department_id", department_ids
    )
    m["refs.department_head"] = missing(
        f["dim_department"], "department_head_id", employee_ids
    )
    if "fact_document_activity" in f:
        activity, workflow = f["fact_document_activity"], f["fact_document_workflow"]
        m["refs.activity_document"] = sum(
            1 for a in activity if not a["document_known"]
        )
        m["refs.activity_actor"] = sum(1 for a in activity if not a["actor_known"])
        m["refs.workflow_document"] = sum(
            1 for w in workflow if not w["document_known"]
        )
        summary = f["workflow_summary"]
        m["totals.workflow_attempts"] = sum(r["workflow_attempts"] for r in summary)
        m["totals.workflow_statuses"] = sum(
            r[f"{s.lower()}_attempts"] for r in summary for s in WORKFLOW_STATUSES
        )
        m["workflow.negative_elapsed"] = sum(
            1
            for w in workflow
            if w["elapsed_seconds"] is not None and w["elapsed_seconds"] < 0
        )
    m["findings.rows"] = len(findings)
    m["findings.duplicates"] = duplicate_rows(findings, FINDING_FIELDS)


# ---------------------------------------------------------------------------
# Upstream evidence: Silver run, quality gate, reconciliation attempt
# ---------------------------------------------------------------------------


@dataclass
class GoldEvidence:
    """Everything the decisions need, gathered read only by the store."""

    deliveries: list[dict[str, Any]]  # bronze_deliveries rows of this batch
    silver_events: list[dict[str, Any]]  # silver_runs rows of this namespace
    quality_rows: list[dict[str, Any]] | None  # QUALITY_FIELDS; None: no table
    reconcile_rows: list[dict[str, Any]] | None  # RECONCILE_FIELDS; None: no table
    schema_problems: dict[str, list[str]]  # Silver inputs and reconciliation_results
    stored_findings: Callable[[str], int] | None = None  # findings of one attempt


@dataclass(frozen=True)
class ReconcileAttempt:
    run_id: str | None
    problem: str = ""
    rules: tuple[dict[str, Any], ...] = ()  # one row per T9 finding rule
    issues: int = 0


def select_reconcile_attempt(
    rows: Sequence[Mapping[str, Any]] | None,
    silver_run: qs.SilverRun,
    quality: rs.QualityAttempt,
    params: GoldParameters,
    variant: str | None,
    stored_findings: Callable[[str], int] | None = None,
) -> ReconcileAttempt:
    """The namespace's latest reconciliation attempt, which must authorize Gold.

    ``rows`` are the reconciliation_runs rows of the Silver namespace. Only
    the latest attempt (by its latest event, then run_id) is considered: if
    it was BLOCKED, FAILED or never finished, or used another Silver run or
    quality attempt, no earlier attempt is used instead, so its findings are
    never counted twice and never taken from stale evidence.
    """
    if rows is None:
        return ReconcileAttempt(None, "reconciliation_runs not found; run 04_reconcile")
    if silver_run.problem or quality.problem:
        return ReconcileAttempt(None, "no passing quality attempt to match it against")
    if not rows:
        return ReconcileAttempt(
            None, f"no reconciliation attempt in {params.namespace}; run 04_reconcile"
        )
    latest: dict[str, tuple] = {}
    for r in rows:
        mark = (r["event_utc"], r["run_id"])
        latest[r["run_id"]] = max(mark, latest.get(r["run_id"], mark))
    run_id = max(latest.values())[1]
    mine = [r for r in rows if r["run_id"] == run_id]

    def fail(why: str) -> ReconcileAttempt:
        return ReconcileAttempt(
            run_id, f"latest reconciliation attempt {run_id}: {why}"
        )

    final = {r["status"] for r in mine if r["rule_code"] == rs.ALL}
    for status in (rs.BLOCKED, rs.FAILED):
        if status in final:
            return fail(
                f"{status}; earlier attempts are not used: fix and rerun 04_reconcile"
            )
    if rs.COMPLETED not in final:
        return fail("no COMPLETED event (still running or interrupted); rerun it")
    names = ("silver_run_id", "quality_run_id", "batch_id", "profile", "variant")
    values = {n: {r[n] for r in mine} for n in (*names, "mode", "reporting_date")}
    if any(len(v) != 1 for v in values.values()):
        return fail("rows disagree on their Silver run, quality run or identity")
    one = {n: next(iter(v)) for n, v in values.items()}
    for name, wanted in (
        ("silver_run_id", silver_run.run_id),
        ("quality_run_id", quality.run_id),
    ):
        if one[name] != wanted:
            return fail(
                f"used {name} {one[name]}, but the current one is {wanted}; stale "
                "evidence cannot authorize a newer state, so run 04_reconcile first"
            )
    wanted = {
        "batch_id": params.batch_id,
        "profile": params.profile,
        "variant": variant,
        "mode": params.mode,
        "reporting_date": params.reporting_date,
    }
    for name, value in wanted.items():
        if one[name] != value:
            return fail(f"{name} {one[name]}, but this run needs {value}")
    rules = [r for r in mine if r["rule_code"] in rs.FINDING_RULES]
    if sorted(r["rule_code"] for r in rules) != sorted(rs.FINDING_RULES):
        return fail("the run log does not have one row per finding rule")
    issues = sum(r["issues"] or 0 for r in rules if r["status"] in (PASS, WARN))
    if stored_findings is not None:
        stored = stored_findings(run_id)
        if stored != issues:
            return fail(
                f"{stored} stored findings, but its run log counts {issues}; the "
                "attempt's findings are incomplete, so rerun 04_reconcile"
            )
    return ReconcileAttempt(run_id, "", tuple(dict(r) for r in rules), issues)


@dataclass(frozen=True)
class Upstream:
    silver_run: qs.SilverRun
    quality: rs.QualityAttempt
    reconciliation: ReconcileAttempt
    identity: dict[str, Any]
    schema: tuple[str, ...]  # Silver input problems found without reading rows

    @property
    def ok(self) -> bool:
        return not (
            self.silver_run.problem
            or self.quality.problem
            or self.reconciliation.problem
            or self.schema
        )


def check_upstream(params: GoldParameters, ev: GoldEvidence) -> Upstream:
    """Decisions that need no Silver rows: runs, gates and table layouts."""
    run = qs.select_silver_run(ev.silver_events, params.batch_id)
    identity = qs.batch_identity(ev.deliveries, run)
    quality = rs.select_quality_attempt(
        ev.quality_rows, run, params.silver, identity["variant"]
    )
    results = ev.schema_problems.get(rs.RESULTS_TABLE, [ss.MISSING_TABLE])
    if results and not (run.problem or quality.problem):
        reconciliation = ReconcileAttempt(
            None,
            f"{rs.RESULTS_TABLE} {'; '.join(results)}: the findings cannot be read; "
            "run 04_reconcile",
        )
    else:
        reconciliation = select_reconcile_attempt(
            ev.reconcile_rows,
            run,
            quality,
            params,
            identity["variant"],
            ev.stored_findings,
        )
    schema = tuple(
        f"{d}: Silver table {'; '.join(ev.schema_problems.get(d, [ss.MISSING_TABLE]))}"
        for d in silver_inputs(params.datasets)
        if ev.schema_problems.get(d, [ss.MISSING_TABLE])
    )
    return Upstream(run, quality, reconciliation, identity, schema)


def context(
    params: GoldParameters,
    upstream: Upstream,
    quality_rows: Sequence[Mapping[str, Any]] | None,
) -> GoldContext:
    """The build context of an authorized upstream state.

    Only the selected Silver run's dataset events and the selected quality
    attempt's rows are kept, so repeated attempts are never summed.
    """
    events = tuple(
        dict(e)
        for e in upstream.silver_run.events
        if e.get("dataset") != ss.RUN_ALL and e["status"] == ss.COMPLETED
    )
    return GoldContext(
        reporting_date=params.reporting_date,
        batch_id=params.batch_id,
        run_id=params.run_id,
        datasets=params.datasets,
        silver_run_id=upstream.silver_run.run_id,
        silver_events=events,
        quality_run_id=upstream.quality.run_id,
        quality_rows=tuple(
            dict(r)
            for r in quality_rows or ()
            if r["run_id"] == upstream.quality.run_id
        ),
        reconciliation_run_id=upstream.reconciliation.run_id,
        reconciliation_rules=upstream.reconciliation.rules,
    )


# ---------------------------------------------------------------------------
# Evaluation: run log rows
# ---------------------------------------------------------------------------


@dataclass
class GoldReport:
    base: dict[str, Any]
    rule_rows: list[dict[str, Any]]
    status: str  # COMPLETED (ready to write) or BLOCKED
    detail: str
    event_utc: datetime

    def event(self, status: str, event_utc: datetime, detail: str = "") -> dict:
        """An attempt-level run log row (item ALL)."""
        return run_row(self.base, ALL, status, event_utc, detail=detail)

    def output(
        self, table: str, rows: int, changes: Mapping[str, int | None], utc: datetime
    ) -> dict[str, Any]:
        """The run log row of one written Gold table."""
        spec = TABLES[table]
        return run_row(
            self.base,
            table,
            WRITTEN,
            utc,
            rows=rows,
            detail=f"{spec.kind.lower()}: {spec.grain}",
            **{k: changes.get(k) for k in ("inserted", "updated", "deleted")},
        )

    def blocking(self) -> list[dict[str, Any]]:
        return [
            r
            for r in self.rule_rows
            if r["severity"] == BLOCKING and r["status"] in (FAIL, NOT_EVALUATED)
        ]

    def summary_rows(self) -> list[dict[str, Any]]:
        names = ("item", "severity", "status", "rows")
        return [
            {n: r[n] for n in names} | {"detail": (r["detail"] or "")[:90]}
            for r in self.rule_rows
        ]


def run_row(
    base: Mapping[str, Any],
    item: str,
    status: str,
    event_utc: datetime,
    rows: int | None = None,
    inserted: int | None = None,
    updated: int | None = None,
    deleted: int | None = None,
    detail: str = "",
) -> dict[str, Any]:
    rule = RULES.get(item)
    table = TABLES.get(item)
    return {
        **base,
        "item": item,
        "category": rule.category if rule else (table.kind if table else "RUN"),
        "severity": rule.severity if rule else None,
        "status": status,
        "rows": rows,
        "inserted": inserted,
        "updated": updated,
        "deleted": deleted,
        "detail": detail[:500],
        "event_utc": event_utc,
    }


def evaluate(
    params: GoldParameters,
    upstream: Upstream,
    model: GoldModel | None,
    event_utc: datetime,
) -> GoldReport:
    """Precondition and validation outcomes for the run log.

    ``model`` is None when ``upstream`` is not ok: Silver rows are then not
    read and nothing is built, because reports are never made from an
    unverified state.
    """
    base = {
        "run_id": params.run_id,
        "silver_run_id": upstream.silver_run.run_id,
        "quality_run_id": upstream.quality.run_id,
        "reconciliation_run_id": upstream.reconciliation.run_id,
        "batch_id": params.batch_id,
        **upstream.identity,
        "silver_namespace": params.namespace,
        "gold_namespace": params.gold_namespace,
        "reporting_date": params.reporting_date,
    }
    rows: list[dict[str, Any]] = []

    def add(code, status, evaluated=None, detail="") -> None:
        rows.append(run_row(base, code, status, event_utc, evaluated, detail=detail))

    run, quality, recon = upstream.silver_run, upstream.quality, upstream.reconciliation
    add(
        "SILVER_RUN_EVIDENCE",
        FAIL if run.problem else PASS,
        1,
        run.problem or f"Silver run {run.run_id}",
    )
    if run.problem and not quality.run_id:
        add("QUALITY_GATE_EVIDENCE", NOT_EVALUATED, detail=quality.problem)
    else:
        add(
            "QUALITY_GATE_EVIDENCE",
            FAIL if quality.problem else PASS,
            1,
            quality.problem
            or f"quality run {quality.run_id} passed for Silver run {run.run_id}; "
            f"{quality.warnings} warning(s) do not block",
        )
    if (run.problem or quality.problem) and not recon.run_id:
        add("RECONCILIATION_EVIDENCE", NOT_EVALUATED, detail=recon.problem)
    else:
        add(
            "RECONCILIATION_EVIDENCE",
            FAIL if recon.problem else PASS,
            1,
            recon.problem
            or f"reconciliation run {recon.run_id} COMPLETED for quality run "
            f"{quality.run_id}; {recon.issues} finding(s)",
        )
    inputs = silver_inputs(params.datasets)
    state = list(upstream.schema)
    if model is not None:
        state += [
            f"{d}: {model.metrics[f'foreign.{d}']} current rows come from another "
            f"batch, so Silver does not show batch {params.batch_id} alone"
            for d in inputs
            if model.metrics.get(f"foreign.{d}", 0)
        ]
    if state:
        add("SILVER_STATE", FAIL, len(inputs), "; ".join(state))
    elif model is None:
        add("SILVER_STATE", NOT_EVALUATED, detail="upstream evidence failed")
    else:
        add(
            "SILVER_STATE",
            PASS,
            len(inputs),
            f"{', '.join(inputs)}: T7 layout, current rows of batch {params.batch_id}",
        )

    blocked = [r for r in rows if r["status"] in (FAIL, NOT_EVALUATED)]
    active = active_rules(params.datasets)
    not_mode = f"not part of {params.mode} mode"
    for code in VALIDATIONS:
        if code not in active:
            add(code, SKIPPED, detail=not_mode)
        elif blocked or model is None:
            add(code, NOT_EVALUATED, detail="blocked by a failed precondition")
        else:
            status, evaluated, detail = _validation(code, model, recon, params)
            add(code, status, evaluated, detail)

    failing = [
        r
        for r in rows
        if r["severity"] == BLOCKING and r["status"] in (FAIL, NOT_EVALUATED)
    ]
    # Table outcomes: SKIPPED outside the mode, NOT_EVALUATED when blocked.
    # A written table gets its WRITTEN row from the notebook after its MERGE.
    for table in TABLES:
        if table not in active_tables(params.datasets):
            needs = ", ".join(TABLES[table].datasets)
            add(table, SKIPPED, detail=f"needs {needs}: {not_mode}")
        elif failing:
            add(table, NOT_EVALUATED, detail="not written: the attempt is blocked")

    if failing:
        status = BLOCKED
        detail = "blocked by " + ", ".join(r["item"] for r in failing)
    else:
        status = COMPLETED
        assert model is not None
        written = [t for t in TABLES if t in model.frames]
        detail = f"{len(written)} table(s) for reporting date {params.reporting_date}"
    return GoldReport(base, rows, status, detail, event_utc)


def _validation(
    code: str, model: GoldModel, recon: ReconcileAttempt, params: GoldParameters
) -> tuple[str, int, str]:
    """(status, evaluated, detail) of one validation rule."""
    m = model.metrics
    tables = [t for t in TABLES if t in model.frames]
    if code == "KEYS_UNIQUE":
        repeated = {t: m[f"duplicates.{t}"] for t in tables if m[f"duplicates.{t}"]}
        evaluated = sum(m[f"rows.{t}"] for t in tables)
        detail = "; ".join(f"{t}: {n} rows share a key" for t, n in repeated.items())
        return (
            (FAIL if repeated else PASS),
            evaluated,
            detail or (f"{len(tables)} tables unique at their grain"),
        )
    if code == "SNAPSHOT_TOTALS":
        snapshot, documents = m["rows.fact_document_snapshot"], m["rows.dim_document"]
        checks = {
            "documents": documents,
            "document_summary": m["totals.document_summary"],
            "ownership_summary": m["totals.ownership_summary"],
            "expiry_summary": m["totals.expiry_summary"],
        }
        wrong = [f"{n} {v}" for n, v in checks.items() if v != snapshot]
        active = m["snapshot.active"]
        for name in ("ownership_summary", "expiry_summary"):
            if m[f"active.{name}"] != active:
                wrong.append(f"{name} active {m[f'active.{name}']} (expected {active})")
        detail = (
            f"{snapshot} snapshot rows ({active} ACTIVE); " + ", ".join(wrong)
            if wrong
            else f"{snapshot} documents, {active} ACTIVE; every summary adds up"
        )
        return (FAIL if wrong else PASS), snapshot, detail
    if code == "WORKFLOW_TOTALS":
        attempts = m["rows.fact_document_workflow"]
        wrong = []
        for name in ("totals.workflow_attempts", "totals.workflow_statuses"):
            if m[name] != attempts:
                wrong.append(f"{name} {m[name]}")
        if m["workflow.negative_elapsed"]:
            wrong.append(f"{m['workflow.negative_elapsed']} negative durations")
        detail = (
            f"{attempts} workflow attempts; " + ", ".join(wrong)
            if wrong
            else f"{attempts} workflow attempts, every summary adds up"
        )
        return (FAIL if wrong else PASS), attempts, detail
    if code == "RECONCILIATION_TOTALS":
        wrong = []
        if m["findings.rows"] != recon.issues:
            wrong.append(f"{m['findings.rows']} findings read, {recon.issues} logged")
        if m["findings.duplicates"]:
            wrong.append(f"{m['findings.duplicates']} repeated document/rule rows")
        for rule in recon.rules:
            if rule["status"] in (PASS, WARN):
                found = model.rule_counts.get(rule["rule_code"], (0, 0))[0]
                if found != (rule["issues"] or 0):
                    wrong.append(f"{rule['rule_code']} {found} != {rule['issues']}")
        detail = "; ".join(wrong) or (
            f"{m['findings.rows']} finding(s) of attempt {recon.run_id} only"
        )
        return (FAIL if wrong else PASS), m["findings.rows"], detail
    if code == "ROW_ACCOUNTING":
        rows = model.frames["data_quality_summary"]
        missing = [d for d in params.datasets if d not in {r["dataset"] for r in rows}]
        unbalanced = [r["dataset"] for r in rows if not r["is_balanced"]]
        problems = [f"no Silver counts for {d}" for d in missing] + [
            f"{d} does not balance" for d in unbalanced
        ]
        detail = "; ".join(problems) or (
            f"{len(rows)} source(s) balance; warning rows stay in accepted"
        )
        return (FAIL if problems else PASS), len(rows), detail
    refs = {k.removeprefix("refs."): v for k, v in m.items() if k.startswith("refs.")}
    hits = {k: v for k, v in refs.items() if v}
    detail = (
        "; ".join(f"{k}: {v}" for k, v in sorted(hits.items()))
        + " (rows kept; reports count them under their own keys)"
        if hits
        else "every reference resolves"
    )
    return (WARN if hits else PASS), sum(m[f"rows.{t}"] for t in tables), detail


# ---------------------------------------------------------------------------
# Preflight (hard stops: nothing is written when one fails)
# ---------------------------------------------------------------------------


class GoldStore(Protocol):
    """What preflight needs from storage. Spark implements it in Databricks."""

    def table_problems(self, name: str, expected: list[tuple[str, str]]) -> list[str]:
        """Problems of an existing table; [MISSING_TABLE] when it does not exist."""
        ...

    def saved_deliveries(self, batch_id: str) -> list[dict[str, Any]]: ...

    def gold_run_ids(self) -> set[str]: ...

    def gold_bindings(self) -> set[tuple[str, str]]:
        """(silver_namespace, profile) of earlier runs in this Gold namespace."""
        ...


@dataclass
class GoldPreflight:
    checks: list[bs.Check] = field(default_factory=list)
    new_tables: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return bool(self.checks) and all(c.status != FAIL for c in self.checks)

    def add(self, name: str, status: str, detail: str = "", dataset: str = "-") -> bool:
        self.checks.append(bs.Check(name, status, detail, dataset))
        return status == PASS

    def failures(self) -> list[bs.Check]:
        return [c for c in self.checks if c.status == FAIL]

    def rows(self) -> list[dict[str, str]]:
        return [c.as_row() for c in self.checks]


def run_preflight(
    raw: Mapping[str, str],
    spark_available: bool,
    new_run_id: Callable[[], str],
    namespace_checks: Callable[[GoldParameters], list[bs.Check]],
    store_factory: Callable[[GoldParameters], GoldStore],
) -> tuple[GoldParameters | None, GoldPreflight]:
    """Checks that must pass before 05_gold records anything.

    Missing upstream evidence is not a preflight failure: it is recorded as a
    BLOCKED attempt with the reason.
    """
    report = GoldPreflight()
    if not report.add(
        "spark.session",
        PASS if spark_available else FAIL,
        "existing notebook session" if spark_available else "no spark session",
    ):
        return None, report
    params, errors = parse_parameters(raw, new_run_id)
    for error in errors:
        report.add("parameters", FAIL, error)
    if params is None:
        return None, report
    report.add(
        "parameters",
        PASS,
        f"catalog {params.silver.catalog}, schemas {params.silver.schemas}, gold "
        f"{params.gold_schema}, profile {params.profile}, batch {params.batch_id}, "
        f"reporting date {params.reporting_date}, run {params.run_id}",
    )
    report.checks.extend(namespace_checks(params))
    if not report.ok:
        return params, report

    store = store_factory(params)
    s = params.silver
    for name, table, columns in (
        (bs.DELIVERY_TABLE, s.delivery_table, bs.expected_columns(None)),
        (ss.RUN_TABLE, s.run_table, list(ss.RUN_COLUMNS)),
        (qs.QUALITY_TABLE, qs.quality_table(s), list(qs.QUALITY_COLUMNS)),
        (rs.RUNS_TABLE, rs.runs_table(s), list(rs.RUN_COLUMNS)),
    ):
        problems = store.table_problems(table, columns)
        if problems == [ss.MISSING_TABLE]:
            report.add("audit.evidence", PASS, "absent: recorded as missing", name)
        elif problems:
            report.add("audit.evidence", FAIL, "; ".join(problems), name)
        else:
            report.add("audit.evidence", PASS, "compatible", name)

    outputs = [(t, params.gold_table(t), list(TABLES[t].columns)) for t in
               active_tables(params.datasets)]  # fmt: skip
    for name, table, columns in [
        *outputs,
        (RUNS_TABLE, params.runs_table, list(RUN_COLUMNS)),
    ]:
        problems = store.table_problems(table, columns)
        if problems == [ss.MISSING_TABLE]:
            report.new_tables.append(name)
            report.add("gold.table", PASS, f"{table} will be created", name)
        elif problems:
            report.add("gold.table", FAIL, "; ".join(problems), name)
        else:
            report.add("gold.table", PASS, f"{table} is compatible", name)
    if not report.ok:
        return params, report
    if RUNS_TABLE not in report.new_tables:
        if params.run_id in store.gold_run_ids():
            report.add("gold.run_id", FAIL, f"run_id {params.run_id} already used")
            return params, report
        bindings = store.gold_bindings()
        wanted = (params.namespace, params.profile)
        if bindings - {wanted}:
            other = ", ".join(f"{n} ({p})" for n, p in sorted(bindings - {wanted}))
            report.add(
                "gold.namespace_binding",
                FAIL,
                f"{params.gold_namespace} already holds reports of {other}; map "
                f"profile {params.profile} to its own Gold schema (for example "
                "gold_small), so scenarios never mix",
            )
            return params, report
    report.add(
        "gold.namespace_binding",
        PASS,
        f"{params.gold_namespace} reports {params.namespace} ({params.profile})",
    )

    deliveries = store.saved_deliveries(params.batch_id)
    identities = {(d.get("profile"), d.get("mode")) for d in deliveries}
    if len(identities) > 1:
        report.add("bronze.batch_identity", FAIL, "mixed profiles or modes")
    elif identities and identities != {(params.profile, params.mode)}:
        profile, mode = next(iter(identities))
        report.add(
            "bronze.batch_identity",
            FAIL,
            f"batch {params.batch_id} was delivered as profile {profile} ({mode} "
            f"mode), but profile {params.profile} was requested",
        )
    else:
        report.add(
            "bronze.batch_identity",
            PASS,
            f"profile {params.profile}"
            if identities
            else "no delivery: recorded as missing evidence",
        )
    return params, report


# ---------------------------------------------------------------------------
# Synthetic probe state for the Databricks parity check
# ---------------------------------------------------------------------------
# Made-up rows (IDs start with G) in which every expiry bucket boundary,
# owner flag, workflow outcome and missing reference appears at least once.
# They go through the T7 reference engine, so they have the real Silver
# layout. They are not fixture answers and are never written to a table.

PROBE_RUN = "0" * 32
PROBE_DATE = date(2026, 3, 1)
OTHER_BATCH = "probe-older-batch"


def _at(day: int, seconds: float = 0) -> str:
    moment = datetime(2026, 2, day, tzinfo=UTC) + timedelta(seconds=seconds)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def probe_inputs() -> dict[str, list[dict[str, Any]]]:
    d, e, v, a = ss._doc, ss._emp, ss._ver, ss._act

    def expiry(days: int) -> str:
        return (PROBE_DATE + timedelta(days=days)).isoformat()

    departments = [
        ss._dep("GD1", department_name="Underwriting", department_head_id="GE1"),
        ss._dep("GD2", department_name="Claims", department_head_id="GX9"),
    ]
    employees = [
        e("GE1", department_id="GD1"),
        e(
            "GE2",
            department_id="GD1",
            employment_status="RESIGNED",
            exit_date="2026-02-01",
        ),  # fmt: skip
        e("GE3", department_id="GD9"),  # unknown department (kept, counted)
    ]

    def doc(i: str, **kw: Any) -> dict[str, Any]:
        return d(i, **{"owner_id": "GE1", **kw})

    documents = [
        doc("GK01", department_id="GD1", expiry_date=expiry(-1), current_version=2),
        doc("GK02", department_id="GD1", owner_id="GE2", expiry_date=expiry(0)),
        doc("GK03", department_id="GD2", owner_id=None, expiry_date=expiry(7)),
        doc(
            "GK04",
            department_id="GD2",
            owner_id="GE2",
            expiry_date=expiry(8),
            document_status="ARCHIVED",
        ),  # fmt: skip
        doc("GK05", department_id="GD1", owner_id="GX7", expiry_date=expiry(30)),
        doc(
            "GK06",
            department_id="GD1",
            expiry_date=expiry(31),
            document_status="EXPIRED",
        ),  # fmt: skip
        doc(
            "GK07", department_id="GD2", expiry_date=expiry(60), document_status="DRAFT"
        ),  # fmt: skip
        doc(
            "GK08",
            department_id="GD2",
            expiry_date=expiry(61),
            document_status="PENDING",
        ),  # fmt: skip
        doc("GK09", department_id="GD9", expiry_date=expiry(90)),  # unknown department
        doc("GK10", department_id="GD1", expiry_date=expiry(91)),
        doc("GK11", department_id="GD1"),  # no expiry date
    ]
    versions = [
        v(i, document, number, modified_by="GE1")
        for i, document, number in (
            ("GV01", "GK01", 1),
            ("GV02", "GK01", 2),
            ("GV03", "GK02", 1),
            ("GV04", "GK03", 1),
            ("GV05", "GK03", 3),  # a gap: version_count 2, highest 3
            ("GV99", "GK99", 1),  # parent missing: kept by Silver, in no snapshot
        )
    ]

    def event(i, doc, kind, workflow, day, seconds=0, actor="GE1"):
        return a(
            i,
            document_id=doc,
            activity_type=kind,
            workflow_id=workflow,
            performed_by=actor,
            activity_timestamp=_at(day, seconds),
        )

    activities = [
        event("GA01", "GK01", "CREATED", None, 1),
        event("GA02", "GK01", "SUBMITTED", "GW01", 2),  # approved after one hour
        event("GA03", "GK01", "APPROVED", "GW01", 2, 3600),
        event("GA04", "GK01", "VIEWED", None, 3),
        event("GA05", "GK01", "VIEWED", None, 4),
        event("GA06", "GK02", "SUBMITTED", "GW02", 2),  # rejected, then resubmitted
        event("GA07", "GK02", "REJECTED", "GW02", 2, 1800),
        event("GA08", "GK02", "SUBMITTED", "GW03", 3),
        event("GA09", "GK02", "APPROVED", "GW03", 3, 7200.5),
        event("GA10", "GK03", "SUBMITTED", "GW04", 5),  # pending
        event("GA11", "GK04", "APPROVED", "GW05", 5),  # no submission: invalid
        event("GA12", "GK05", "SUBMITTED", "GW06", 5),  # two decisions: invalid
        event("GA13", "GK05", "APPROVED", "GW06", 6),
        event("GA14", "GK05", "REJECTED", "GW06", 7),
        event("GA15", "GK07", "SUBMITTED", "GW07", 5),  # two submissions: ambiguous
        event("GA16", "GK07", "SUBMITTED", "GW07", 6),
        event("GA17", "GK07", "APPROVED", "GW07", 7),
        event("GA18", "GK08", "SUBMITTED", "GW08", 5),  # resubmitted, undecided
        event("GA19", "GK08", "SUBMITTED", "GW08", 6),
        event("GA21", "GK09", "SUBMITTED", "GW09", 5),  # same time, decision first
        event("GA20", "GK09", "APPROVED", "GW09", 5),
        event("GA22", "GK10", "SUBMITTED", "GW10", 5),  # same time, submission first
        event("GA23", "GK10", "APPROVED", "GW10", 5),
        event("GA24", "GK99", "SUBMITTED", "GW11", 5, actor="GX8"),  # unknown refs
        event("GA25", "GK99", "APPROVED", "GW11", 6, actor="GX8"),
        event("GA26", "GK11", "APPROVED", None, 5),  # decision outside a workflow
        event("GA27", "GK11", "VIEWED", None, 8),
    ]
    activities.append(dict(activities[-1]))  # an exact duplicate: collapsed by T7
    rows = {
        "departments": departments,
        "employees": employees,
        "documents": documents,
        "document_versions": versions,
        "document_activities": activities,
    }
    return {
        name: ss.synthetic_bronze_rows(name, values) for name, values in rows.items()
    }


def probe_state() -> tuple[
    dict[str, list[dict[str, Any]]], list[dict[str, Any]], GoldContext
]:
    """Silver-shaped inputs, findings and a context of the probe batch.

    One valid VIEWED event is moved to another batch, so the Silver state
    measure has a failing row in the probe without changing any report.
    """
    result = ss.run_reference(
        probe_inputs(),
        {},
        [],
        GOLD_INPUTS,
        PROBE_RUN,
        datetime(2026, 2, 20, tzinfo=UTC),
    )
    tables = {d: [dict(r) for r in result.tables[d]] for d in GOLD_INPUTS}
    viewed = next(
        r for r in tables["document_activities"] if r["activity_id"] == "GA04"
    )
    viewed["batch_id"] = OTHER_BATCH
    findings = [
        {"document_id": doc, "rule_code": rule}
        for rule, doc in (
            ("ARCHIVE_CONFLICT", "GK01"),
            ("VERSION_MISMATCH", "GK01"),  # two rules, one document
            ("MISSING_RMS", "GK03"),
            ("QUARANTINED_RMS", "GK05"),
            ("INVALID_SEQUENCE", "GK04"),
            ("INVALID_SEQUENCE", "GK05"),
            ("MISSING_DMS", "GK98"),  # RMS-only orphan: no document row
        )
    ]
    issues = Counter(f["rule_code"] for f in findings)
    rules = tuple(
        {
            "rule_code": code,
            "category": rs.RULES[code].category,
            "severity": rs.RULES[code].severity,
            "status": WARN if issues[code] else PASS,
            "evaluated": 11,
            "issues": issues[code],
        }
        for code in rs.FINDING_RULES
    )
    events = tuple(
        {"dataset": d, **counts.as_row()} for d, counts in result.accounting.items()
    )
    quality = (
        {"run_id": PROBE_RUN, "dataset": "documents", "status": WARN},
        {"run_id": PROBE_RUN, "dataset": "documents", "status": PASS},
    )
    ctx = GoldContext(
        reporting_date=PROBE_DATE,
        batch_id=ss.PROBE_BATCH,
        run_id=PROBE_RUN,
        datasets=bs.MODE_DATASETS[bs.FULL_MODE],
        silver_run_id=PROBE_RUN,
        silver_events=events,
        quality_run_id=PROBE_RUN,
        quality_rows=quality,
        reconciliation_run_id=PROBE_RUN,
        reconciliation_rules=rules,
    )
    return tables, findings, ctx


def compare_models(expected: GoldModel, actual: Mapping[str, list[dict]]) -> list[str]:
    """Differences of the Spark tables (parsed JSON rows) from the reference."""
    problems = []
    for name, rows in expected.frames.items():
        columns = TABLES[name].names
        if name not in actual:
            problems.append(f"{name}: not built by Spark")
        elif ss.canonical_rows(rows, columns) != ss.canonical_rows(
            actual[name], columns
        ):
            problems.append(f"{name}: rows differ")
    for name in sorted(set(actual) - set(expected.frames)):
        problems.append(f"{name}: built only by Spark")
    return problems
