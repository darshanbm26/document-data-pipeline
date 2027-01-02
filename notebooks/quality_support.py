"""Quality rules, gate decisions and a reference measurement engine (T8, no Spark).

A plain Python module beside ``03_quality.py``, following the T6 and T7 layout:
``quality_support.py`` holds everything that can be decided without Spark, and
``quality_spark.py`` measures the Delta tables with PySpark in Databricks.

What 03_quality checks (architecture sections 6, 16, 18 and 19)
-----------------------------------------------------------------
It reads, never writes, the Bronze delivery log, the Bronze rows of the
batch, the Silver run log (``silver_runs``), the Silver tables of the
namespace and ``quarantine_records``. It writes only its own rule outcomes to
``<audit>.data_quality_results``.

Each rule has a severity:

- ``BLOCKING``: a ``FAIL`` (or ``NOT_EVALUATED``, when its evidence is
  missing) fails the quality gate. The notebook then raises, so no dependent
  step (reconciliation, Gold, publication) can run on this state.
- ``WARNING``: a finding for human review (``WARN``). It never blocks; the
  rows it counts stay accepted in Silver.

Datasets outside the profile's mode are recorded as ``SKIPPED`` (section 16).
Missing evidence is never read as success: a rule that cannot be evaluated is
``NOT_EVALUATED`` with the reason.

Two measurement engines
-----------------------
The rules are measured as plain counts (``Measure``): how many rows were
evaluated, how many failed, and a few sample keys. ``measure_state`` below
computes them from Python rows (local tests); ``quality_spark.measure_state``
computes the same counts with DataFrame aggregations. In Databricks the
notebook runs both on the synthetic ``probe_state`` and stops before writing
if they differ. ``evaluate`` turns the counts into outcomes; it is shared.

Which Silver state is evaluated
-------------------------------
The namespace's latest Silver run (by its ``STARTED`` event) must be
``COMPLETED`` and must be a run of the requested batch. Its per-dataset
events provide the accounting; earlier attempts of the batch are never
summed, so a replay is not double counted. If the state has moved on to
another batch, or the latest run failed or never finished, the gate is
blocked with the reason.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any, Protocol

try:  # Databricks: the modules sit beside the notebook, as in T6 and T7.
    import bronze_support as bs
    import silver_support as ss
except ModuleNotFoundError:  # Local pytest imports the repository package.
    from notebooks import bronze_support as bs
    from notebooks import silver_support as ss

# ---------------------------------------------------------------------------
# Names, statuses and severities
# ---------------------------------------------------------------------------

QUALITY_TABLE = "data_quality_results"
ALL = "ALL"

PASS, FAIL, SKIPPED = bs.PASS, bs.FAIL, bs.SKIPPED
WARN = "WARN"
NOT_EVALUATED = "NOT_EVALUATED"
STATUSES = (PASS, FAIL, WARN, SKIPPED, NOT_EVALUATED)

BLOCKING = "BLOCKING"
WARNING = "WARNING"

# Load types. Every T5 batch is a full extract (section 4: "Start with full
# loads"), so every delivery today is a FULL_SNAPSHOT. INCREMENTAL feeds
# arrive with T11; their zero-change case is already decided here (section 19).
FULL_SNAPSHOT = "FULL_SNAPSHOT"
INCREMENTAL = "INCREMENTAL"
CURRENT_LOAD_TYPE = FULL_SNAPSHOT

# Section 19 thresholds (project assumptions, stated in section 6).
REJECTION_LIMIT = (5, 100)  # rejected / received <= 5 %; exactly 5 % passes
OWNER_COMPLETENESS_MIN = (98, 100)  # below 98 % is flagged for review

SAMPLE_LIMIT = 5
OWNER_FLAGS = (ss.VALID, ss.MISSING_OWNER, ss.INVALID_OWNER, ss.INACTIVE_OWNER)


class QualityError(Exception):
    """A problem that stops 03_quality before any result is written."""


class QualityGateFailed(QualityError):
    """Raised after the results are written when a blocking rule did not pass."""


# ---------------------------------------------------------------------------
# Rule catalogue
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Rule:
    code: str
    category: str
    severity: str
    description: str
    threshold: float | None = None
    comparison: str | None = None  # how measured_value is compared to threshold


_RULES = (
    Rule(
        "SILVER_RUN_EVIDENCE",
        "EVIDENCE",
        BLOCKING,
        "The namespace's latest Silver run is a COMPLETED run of this batch",
    ),
    Rule(
        "UPSTREAM_EVIDENCE",
        "EVIDENCE",
        BLOCKING,
        "A COMPLETED Bronze delivery and a COMPLETED Silver dataset event exist",
    ),
    Rule(
        "SCHEMA_CONTRACT",
        "SCHEMA",
        BLOCKING,
        "The Silver table is Delta with the exact expected columns and types",
    ),
    Rule(
        "SOURCE_COUNT_MATCH",
        "ACCOUNTING",
        BLOCKING,
        "Manifest, completed Bronze load, Bronze rows and Silver received agree",
    ),
    Rule(
        "EMPTY_SNAPSHOT",
        "ACCOUNTING",
        BLOCKING,
        "A required full snapshot is not empty (a zero-change incremental feed is)",
    ),
    Rule(
        "ROW_ACCOUNTING",
        "ACCOUNTING",
        BLOCKING,
        "received = accepted + duplicate + superseded + rejected",
    ),
    Rule(
        "REJECTION_THRESHOLD",
        "ACCOUNTING",
        BLOCKING,
        "rejected / received is at most 5 % for a nonempty required source",
        threshold=REJECTION_LIMIT[0] / REJECTION_LIMIT[1],
        comparison="<=",
    ),
    Rule(
        "STATE_ROW_COUNT",
        "ACCOUNTING",
        BLOCKING,
        "Silver rows = inserted + updated + unchanged of the evaluated Silver run",
    ),
    Rule(
        "DUPLICATES_COLLAPSED",
        "ACCOUNTING",
        WARNING,
        "Exact duplicate source rows that Silver collapsed",
    ),
    Rule(
        "QUARANTINE_ACCOUNTING",
        "QUARANTINE",
        BLOCKING,
        "Every rejected row is quarantined with known reason codes and its payload",
    ),
    Rule(
        "REJECTED_MISSING_VALUES",
        "QUARANTINE",
        WARNING,
        "Rows rejected for a missing primary ID or required field",
    ),
    Rule(
        "REJECTED_INVALID_DATES",
        "QUARANTINE",
        WARNING,
        "Rows rejected for an invalid date or timestamp",
    ),
    Rule(
        "REJECTED_INVALID_TYPES",
        "QUARANTINE",
        WARNING,
        "Rows rejected for an invalid integer, Boolean or details object",
    ),
    Rule(
        "REJECTED_INVALID_STATUS",
        "QUARANTINE",
        WARNING,
        "Rows rejected for a status outside the allowed values",
    ),
    Rule(
        "REJECTED_RULE_VIOLATIONS",
        "QUARANTINE",
        WARNING,
        "Rows rejected for a nonpositive, negative or inverted value",
    ),
    Rule(
        "REJECTED_CONFLICTS",
        "QUARANTINE",
        WARNING,
        "Rows rejected as conflicting ties or duplicate secondary keys",
    ),
    Rule(
        "REQUIRED_FIELDS",
        "COMPLETENESS",
        BLOCKING,
        "Required, derived and lineage columns are populated",
    ),
    Rule(
        "PRIMARY_KEY_UNIQUE",
        "UNIQUENESS",
        BLOCKING,
        "The primary business key is present and unique",
    ),
    Rule(
        "BUSINESS_KEY_UNIQUE",
        "UNIQUENESS",
        BLOCKING,
        "The secondary business key is unique",
    ),
    Rule(
        "ALLOWED_VALUES",
        "VALIDITY",
        BLOCKING,
        "Statuses and owner flags are within the allowed values",
    ),
    Rule(
        "VALID_RANGES",
        "VALIDITY",
        BLOCKING,
        "Positive versions and retention, nonnegative sizes, ordered dates",
    ),
    Rule(
        "REFERENTIAL_INTEGRITY",
        "REFERENCES",
        WARNING,
        "Referenced departments, employees, documents and versions exist",
    ),
    Rule(
        "OWNER_FLAG_CONSISTENCY",
        "OWNERSHIP",
        BLOCKING,
        "owner_flag agrees with the current Silver employees",
    ),
    Rule(
        "OWNER_MISSING",
        "OWNERSHIP",
        WARNING,
        "Documents with owner_flag MISSING_OWNER",
    ),
    Rule(
        "OWNER_INVALID",
        "OWNERSHIP",
        WARNING,
        "Documents with owner_flag INVALID_OWNER",
    ),
    Rule(
        "OWNER_INACTIVE",
        "OWNERSHIP",
        WARNING,
        "Documents with owner_flag INACTIVE_OWNER",
    ),
    Rule(
        "OWNER_COMPLETENESS",
        "OWNERSHIP",
        WARNING,
        "Share of documents whose owner is recorded and a known employee",
        threshold=OWNER_COMPLETENESS_MIN[0] / OWNER_COMPLETENESS_MIN[1],
        comparison=">=",
    ),
    Rule(
        "VERSION_GAPS",
        "VERSIONS",
        WARNING,
        "Versions whose predecessor version number is missing",
    ),
    Rule(
        "LATEST_VERSION_FLAG",
        "VERSIONS",
        BLOCKING,
        "is_latest_version marks exactly the highest version of each document",
    ),
    Rule(
        "QUALITY_GATE",
        "GATE",
        BLOCKING,
        "No blocking rule failed or lacked evidence",
    ),
)
RULES: dict[str, Rule] = {rule.code: rule for rule in _RULES}

# Rejected rows by reason group (every Silver reason code belongs to one).
QUARANTINE_GROUPS: dict[str, tuple[str, ...]] = {
    "REJECTED_MISSING_VALUES": (ss.MISSING_PRIMARY_ID, ss.MISSING_REQUIRED_FIELD),
    "REJECTED_INVALID_DATES": (ss.INVALID_DATE, ss.INVALID_TIMESTAMP),
    "REJECTED_INVALID_TYPES": (
        ss.INVALID_INTEGER,
        ss.INVALID_BOOLEAN,
        ss.INVALID_DETAILS,
    ),
    "REJECTED_INVALID_STATUS": (ss.INVALID_STATUS,),
    "REJECTED_RULE_VIOLATIONS": (
        ss.NONPOSITIVE_VERSION,
        ss.NONPOSITIVE_RETENTION,
        ss.NEGATIVE_SIZE,
        ss.EXIT_BEFORE_JOINING,
        ss.EXPIRY_BEFORE_CREATION,
        ss.INVERTED_RETENTION_DATES,
    ),
    "REJECTED_CONFLICTS": (
        ss.CONFLICTING_TIE,
        ss.DUPLICATE_VERSION_NUMBER,
        ss.DUPLICATE_DOCUMENT_REGISTRATION,
    ),
}
KNOWN_REASONS = tuple(sorted(c for codes in QUARANTINE_GROUPS.values() for c in codes))


@dataclass(frozen=True)
class Reference:
    """Child columns of a dataset that must exist as parent columns."""

    columns: tuple[str, ...]
    parent: str
    parent_columns: tuple[str, ...]


# Within-source and WMS references that Silver flags as warnings (section 18).
# records.document_id -> documents is cross-system reconciliation (T9).
REFERENCES: dict[str, tuple[Reference, ...]] = {
    "departments": (Reference(("department_head_id",), "employees", ("employee_id",)),),
    "employees": (Reference(("department_id",), "departments", ("department_id",)),),
    "documents": (Reference(("department_id",), "departments", ("department_id",)),),
    "document_versions": (
        Reference(("document_id",), "documents", ("document_id",)),
        Reference(("modified_by",), "employees", ("employee_id",)),
    ),
    "document_activities": (
        Reference(("document_id",), "documents", ("document_id",)),
        Reference(
            ("document_id", "version_number"),
            "document_versions",
            ("document_id", "version_number"),
        ),
        Reference(("performed_by",), "employees", ("employee_id",)),
    ),
}
REFERENCE_SKIPPED = {
    "records": "records -> documents is cross-system reconciliation (T9)"
}

EVIDENCE_RULES = ("UPSTREAM_EVIDENCE",)
ACCOUNTING_RULES = (
    "SOURCE_COUNT_MATCH",
    "EMPTY_SNAPSHOT",
    "ROW_ACCOUNTING",
    "REJECTION_THRESHOLD",
    "STATE_ROW_COUNT",
    "DUPLICATES_COLLAPSED",
    "QUARANTINE_ACCOUNTING",
    *QUARANTINE_GROUPS,
)
OWNER_RULES = (
    "OWNER_FLAG_CONSISTENCY",
    "OWNER_MISSING",
    "OWNER_INVALID",
    "OWNER_INACTIVE",
    "OWNER_COMPLETENESS",
)
VERSION_RULES = ("VERSION_GAPS", "LATEST_VERSION_FLAG")


def state_rules(dataset: str) -> tuple[str, ...]:
    """Rules measured on the current Silver table of a dataset, in order."""
    spec = ss.DATASETS[dataset]
    rules = ["REQUIRED_FIELDS", "PRIMARY_KEY_UNIQUE"]
    if spec.unique:
        rules.append("BUSINESS_KEY_UNIQUE")
    if allowed_columns(dataset):
        rules.append("ALLOWED_VALUES")
    if spec.rules:
        rules.append("VALID_RANGES")
    if dataset in REFERENCES or dataset in REFERENCE_SKIPPED:
        rules.append("REFERENTIAL_INTEGRITY")
    if dataset == "documents":
        rules.extend(OWNER_RULES)
    if dataset == "document_versions":
        rules.extend(VERSION_RULES)
    return tuple(rules)


def dataset_rules(dataset: str) -> tuple[str, ...]:
    """Every rule recorded for one dataset, in report order."""
    return (
        *EVIDENCE_RULES,
        "SCHEMA_CONTRACT",
        *ACCOUNTING_RULES,
        *state_rules(dataset),
    )


def required_columns(dataset: str) -> list[str]:
    """Columns that must never be NULL in a Silver table."""
    spec = ss.DATASETS[dataset]
    names = [f.name for f in spec.fields if f.required and f.kind != ss.DETAILS]
    names += [name for name, _ in ss.DERIVED_COLUMNS.get(dataset, ())]
    names += [ss.WARNING_COLUMN, *(n for n, _ in ss.LINEAGE_COLUMNS), ss.RUN_ID_COLUMN]
    return names


def allowed_columns(dataset: str) -> dict[str, tuple[str, ...]]:
    """Columns with a closed list of values (section 18 statuses, owner_flag)."""
    allowed = {
        f.name: f.allowed for f in ss.DATASETS[dataset].fields if f.kind == ss.STATUS
    }
    if dataset == "documents":
        allowed["owner_flag"] = OWNER_FLAGS
    return allowed


QUALITY_COLUMNS: tuple[tuple[str, str], ...] = (
    ("run_id", "string"),
    ("silver_run_id", "string"),
    ("batch_id", "string"),
    ("profile", "string"),
    ("variant", "string"),
    ("mode", "string"),
    ("silver_namespace", "string"),
    ("reporting_date", "date"),
    ("dataset", "string"),
    ("rule_code", "string"),
    ("category", "string"),
    ("severity", "string"),
    ("status", "string"),
    ("evaluated", "bigint"),
    ("failed", "bigint"),
    ("measured_value", "double"),
    ("threshold", "double"),
    ("comparison", "string"),
    ("sample_keys", "array<string>"),
    ("detail", "string"),
    ("evaluated_utc", "timestamp"),
)
# One result per attempt, dataset and rule (section 19: "by run, dataset and rule").
QUALITY_KEY = ("run_id", "dataset", "rule_code")


def quality_table(params: ss.SilverParameters) -> str:
    return bs.quote_name(
        params.catalog, params.schemas["audit"], params.table_prefix + QUALITY_TABLE
    )


# ---------------------------------------------------------------------------
# Measurements (what both engines produce)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Measure:
    evaluated: int
    failed: int
    samples: tuple[str, ...] = ()


@dataclass(frozen=True)
class QuarantineFacts:
    """Quarantine rows of one batch and dataset."""

    rows: int = 0
    incomplete: int = 0  # no reason codes, unknown codes or no payload
    # (group rule, rows, sample keys) for every QUARANTINE_GROUPS entry.
    groups: tuple[tuple[str, int, tuple[str, ...]], ...] = tuple(
        (g, 0, ()) for g in QUARANTINE_GROUPS
    )

    def group(self, rule: str) -> tuple[int, tuple[str, ...]]:
        (found,) = [(n, keys) for g, n, keys in self.groups if g == rule]
        return found


@dataclass
class StateFacts:
    """Counts measured on the Silver tables and the quarantine of a namespace."""

    rows: dict[str, int] = field(default_factory=dict)
    measures: dict[tuple[str, str], Measure] = field(default_factory=dict)
    quarantine: dict[str, QuarantineFacts] = field(default_factory=dict)


def key_text(row: Mapping[str, Any], names: Sequence[str]) -> str:
    """Sample key text; the Spark engine builds the same with concat_ws."""
    return "|".join("" if row[n] is None else str(row[n]) for n in names)


def samples(keys: Iterable[str]) -> tuple[str, ...]:
    return tuple(sorted(keys)[:SAMPLE_LIMIT])


def _row_measure(
    rows: Sequence[Mapping[str, Any]], key: Sequence[str], fails: Callable
) -> Measure:
    failing = [key_text(row, key) for row in rows if fails(row)]
    return Measure(len(rows), len(failing), samples(failing))


def _group_measure(rows: Sequence[Mapping[str, Any]], names: Sequence[str]) -> Measure:
    """Rows sharing a key with another row, or with a NULL in the key."""
    groups = Counter(tuple(row[n] for n in names) for row in rows)
    bad = {g: n for g, n in groups.items() if n > 1 or any(v is None for v in g)}
    texts = [key_text(dict(zip(names, g, strict=True)), names) for g in bad]
    return Measure(len(rows), sum(bad.values()), samples(texts))


def _unique_measure(rows: Sequence[Mapping[str, Any]], names: Sequence[str]) -> Measure:
    """Secondary key: rows sharing a complete value with another row."""
    complete = [row for row in rows if all(row[n] is not None for n in names)]
    groups = Counter(tuple(row[n] for n in names) for row in complete)
    bad = {g: n for g, n in groups.items() if n > 1}
    texts = [key_text(dict(zip(names, g, strict=True)), names) for g in bad]
    return Measure(len(rows), sum(bad.values()), samples(texts))


def measure_state(
    tables: Mapping[str, Sequence[Mapping[str, Any]]],
    quarantine: Sequence[Mapping[str, Any]] | None,
    batch_id: str,
) -> StateFacts:
    """Reference engine: every state rule as counts, from Python rows.

    ``tables`` holds the Silver tables that passed the schema check. A rule
    that needs a table that is not there is simply not measured, and
    ``evaluate`` records it as NOT_EVALUATED.
    """
    facts = StateFacts()
    for dataset, rows in tables.items():
        facts.rows[dataset] = len(rows)
        _measure_dataset(facts.measures, dataset, rows, tables)
    if quarantine is not None:
        for dataset in tables:
            facts.quarantine[dataset] = quarantine_facts(
                [
                    q
                    for q in quarantine
                    if q["batch_id"] == batch_id and q["dataset"] == dataset
                ]
            )
    return facts


def _measure_dataset(
    m: dict[tuple[str, str], Measure],
    dataset: str,
    rows: Sequence[Mapping[str, Any]],
    tables: Mapping[str, Sequence[Mapping[str, Any]]],
) -> None:
    spec = ss.DATASETS[dataset]
    key = list(spec.key)
    required = required_columns(dataset)
    m[dataset, "REQUIRED_FIELDS"] = _row_measure(
        rows, key, lambda r: any(r[c] is None for c in required)
    )
    m[dataset, "PRIMARY_KEY_UNIQUE"] = _group_measure(rows, key)
    if spec.unique:
        m[dataset, "BUSINESS_KEY_UNIQUE"] = _unique_measure(rows, spec.unique[0])
    allowed = allowed_columns(dataset)
    if allowed:
        m[dataset, "ALLOWED_VALUES"] = _row_measure(
            rows,
            key,
            lambda r: any(
                r[c] is not None and r[c] not in values for c, values in allowed.items()
            ),
        )
    if spec.rules:
        m[dataset, "VALID_RANGES"] = _row_measure(
            rows, key, lambda r: any(ss.rule_fails(rule, r) for rule in spec.rules)
        )
    references = REFERENCES.get(dataset, ())
    if references and all(ref.parent in tables for ref in references):
        parents = {
            ref: {tuple(p[c] for c in ref.parent_columns) for p in tables[ref.parent]}
            for ref in references
        }

        def broken(row: Mapping[str, Any]) -> bool:
            for ref in references:
                values = tuple(row[c] for c in ref.columns)
                if all(v is not None for v in values) and values not in parents[ref]:
                    return True
            return False

        m[dataset, "REFERENTIAL_INTEGRITY"] = _row_measure(rows, key, broken)
    if dataset == "documents":
        _measure_owners(m, rows, tables.get("employees"))
    if dataset == "document_versions":
        _measure_versions(m, rows)


def _measure_owners(m: dict, rows: Sequence[Mapping], employees) -> None:
    key = ["document_id"]
    for rule, flag in (
        ("OWNER_MISSING", ss.MISSING_OWNER),
        ("OWNER_INVALID", ss.INVALID_OWNER),
        ("OWNER_INACTIVE", ss.INACTIVE_OWNER),
    ):
        m["documents", rule] = _row_measure(
            rows, key, lambda r, flag=flag: r["owner_flag"] == flag
        )
    m["documents", "OWNER_COMPLETENESS"] = _row_measure(
        rows,
        key,
        lambda r: r["owner_flag"] in (ss.MISSING_OWNER, ss.INVALID_OWNER),
    )
    if employees is not None:
        # One status per employee ID, as the Spark engine (min of repeats).
        # Spark's min() ignores NULL, so a NULL status counts only when it is
        # the only one.
        status: dict[str, str | None] = {}
        for e in employees:
            eid, value = e["employee_id"], e["employment_status"]
            known = status.get(eid)
            if value is None:
                status.setdefault(eid, None)
            else:
                status[eid] = value if known is None else min(known, value)
        by_id = {eid: {"employment_status": s} for eid, s in status.items()}
        m["documents", "OWNER_FLAG_CONSISTENCY"] = _row_measure(
            rows, key, lambda r: r["owner_flag"] != ss.owner_flag(r["owner_id"], by_id)
        )


def _measure_versions(m: dict, rows: Sequence[Mapping]) -> None:
    key = ["version_id"]
    pairs = {(r["document_id"], r["version_number"]) for r in rows}
    newest: dict[str, int] = {}
    for document_id, number in pairs:
        if document_id is not None and number is not None:
            newest[document_id] = max(number, newest.get(document_id, number))
    m["document_versions", "VERSION_GAPS"] = _row_measure(
        rows,
        key,
        lambda r: (
            r["version_number"] is not None
            and r["version_number"] > 1
            and (
                r["document_id"] is None
                or (r["document_id"], r["version_number"] - 1) not in pairs
            )
        ),
    )
    m["document_versions", "LATEST_VERSION_FLAG"] = _row_measure(
        rows,
        key,
        lambda r: r["is_latest_version"] != _is_newest(r, newest),
    )


def _is_newest(row: Mapping[str, Any], newest: Mapping[str, int]) -> bool:
    number = row["version_number"]
    return number is not None and number == newest.get(row["document_id"])


def quarantine_incomplete(row: Mapping[str, Any]) -> bool:
    codes = row.get("reason_codes") or []
    return (
        not codes
        or any(code not in KNOWN_REASONS for code in codes)
        or not row.get("original_payload")
    )


def quarantine_sample(row: Mapping[str, Any]) -> str:
    """Business key, or the source row position when the ID is missing."""
    if row.get("business_key") is not None:
        return str(row["business_key"])
    return f"row {row.get('source_row_position')}"


def quarantine_facts(rows: Sequence[Mapping[str, Any]]) -> QuarantineFacts:
    groups = []
    for rule, codes in QUARANTINE_GROUPS.items():
        hits = [r for r in rows if set(r.get("reason_codes") or []) & set(codes)]
        groups.append((rule, len(hits), samples(quarantine_sample(r) for r in hits)))
    groups = tuple(groups)
    return QuarantineFacts(
        rows=len(rows),
        incomplete=sum(1 for r in rows if quarantine_incomplete(r)),
        groups=groups,
    )


# ---------------------------------------------------------------------------
# Evidence and the evaluated Silver run
# ---------------------------------------------------------------------------


@dataclass
class QualityEvidence:
    """Everything evaluate() needs, gathered by the store (Spark or fake)."""

    deliveries: list[dict[str, Any]]  # bronze_deliveries rows of this batch
    bronze_rows: dict[str, int | None]  # Bronze rows of batch and file; None: no table
    silver_events: list[dict[str, Any]]  # silver_runs rows of this namespace
    schema_problems: dict[str, list[str]]  # Silver datasets and quarantine_records
    state: StateFacts | None = None


@dataclass(frozen=True)
class SilverRun:
    run_id: str | None
    events: tuple[dict[str, Any], ...] = ()
    problem: str = ""


def select_silver_run(events: Sequence[Mapping[str, Any]], batch_id: str) -> SilverRun:
    """The namespace's latest Silver run, which must be a completed run of the
    requested batch. ``events`` are the silver_runs rows of one namespace."""
    starts = [
        e
        for e in events
        if e.get("dataset") == ss.RUN_ALL and e["status"] == ss.STARTED
    ]
    if not starts:
        return SilverRun(None, (), "no Silver run in this namespace; run 02_silver")
    latest = max(starts, key=lambda e: (e["event_utc"], e["run_id"]))
    run_id = latest["run_id"]
    mine = tuple(dict(e) for e in events if e.get("run_id") == run_id)
    if latest["batch_id"] != batch_id:
        return SilverRun(
            None,
            (),
            f"the latest Silver run {run_id} in this namespace processed batch "
            f"{latest['batch_id']}; Silver no longer shows the state of batch "
            f"{batch_id}, so run 03_quality for {latest['batch_id']}",
        )
    final = [
        e["status"]
        for e in mine
        if e.get("dataset") == ss.RUN_ALL and e["status"] in (ss.COMPLETED, ss.FAILED)
    ]
    if ss.FAILED in final:
        return SilverRun(
            run_id, mine, f"Silver run {run_id} FAILED; rerun 02_silver first"
        )
    if ss.COMPLETED not in final:
        return SilverRun(
            run_id,
            mine,
            f"Silver run {run_id} has no COMPLETED event (still running or "
            "interrupted); rerun 02_silver first",
        )
    return SilverRun(run_id, mine)


def delivery_problems(events: Sequence[Mapping[str, Any]]) -> list[str]:
    """A completed, consistent Bronze delivery (the checks 02_silver made)."""
    if not events:
        return ["no Bronze delivery recorded; run 01_bronze"]
    fingerprints = {tuple(e.get(n) for n in bs.FINGERPRINT_FIELDS) for e in events}
    if len(fingerprints) != 1:
        return ["conflicting Bronze delivery fingerprints"]
    completed = [e for e in events if e.get("status") == bs.COMPLETED]
    if not completed:
        return ["Bronze delivery started but never completed; rerun 01_bronze"]
    return []


def batch_identity(
    deliveries: Sequence[Mapping[str, Any]], run: SilverRun
) -> dict[str, Any]:
    """profile, variant and mode of the batch, for the audit rows."""
    for source in (deliveries, run.events):
        values = {(e.get("profile"), e.get("variant"), e.get("mode")) for e in source}
        if len(values) == 1:
            profile, variant, mode = next(iter(values))
            return {"profile": profile, "variant": variant, "mode": mode}
    return {"profile": None, "variant": None, "mode": None}


# ---------------------------------------------------------------------------
# Evaluation
# ---------------------------------------------------------------------------


@dataclass
class QualityReport:
    rows: list[dict[str, Any]]
    silver_run_id: str | None

    @property
    def gate(self) -> dict[str, Any]:
        return next(r for r in self.rows if r["rule_code"] == "QUALITY_GATE")

    @property
    def passed(self) -> bool:
        return self.gate["status"] == PASS

    def blocking_failures(self) -> list[dict[str, Any]]:
        return [r for r in self.rows if blocks(r)]

    def warnings(self) -> list[dict[str, Any]]:
        return [r for r in self.rows if r["status"] == WARN]

    def summary_rows(self) -> list[dict[str, Any]]:
        names = ("dataset", "rule_code", "severity", "status", "evaluated", "failed")
        return [
            {n: r[n] for n in names} | {"detail": r["detail"][:90]}
            for r in self.rows
            if r["status"] != SKIPPED
        ]


def blocks(row: Mapping[str, Any]) -> bool:
    return (
        row["severity"] == BLOCKING
        and row["rule_code"] != "QUALITY_GATE"
        and row["status"] in (FAIL, NOT_EVALUATED)
    )


def _status(rule: Rule, failed: int) -> str:
    if failed == 0:
        return PASS
    return FAIL if rule.severity == BLOCKING else WARN


def evaluate(
    params: ss.SilverParameters,
    evidence: QualityEvidence,
    evaluated_utc: datetime,
    load_types: Mapping[str, str] | None = None,
) -> QualityReport:
    """Turn the evidence into one result per dataset and rule, plus the gate."""
    run = select_silver_run(evidence.silver_events, params.batch_id)
    identity = batch_identity(evidence.deliveries, run)
    base = {
        "run_id": params.run_id,
        "silver_run_id": run.run_id,
        "batch_id": params.batch_id,
        **identity,
        "silver_namespace": params.namespace,
        "reporting_date": params.reporting_date,
        "evaluated_utc": evaluated_utc,
    }
    rows: list[dict[str, Any]] = []

    def add(
        dataset: str,
        code: str,
        status: str,
        evaluated: int | None = None,
        failed: int | None = None,
        detail: str = "",
        measured: float | None = None,
        sample_keys: Sequence[str] = (),
    ) -> None:
        rule = RULES[code]
        rows.append(
            {
                **base,
                "dataset": dataset,
                "rule_code": code,
                "category": rule.category,
                "severity": rule.severity,
                "status": status,
                "evaluated": evaluated,
                "failed": failed,
                # float, never int: Spark's DoubleType refuses Python ints.
                "measured_value": (
                    None if measured is None else round(float(measured), 6)
                ),
                "threshold": rule.threshold,
                "comparison": rule.comparison,
                "sample_keys": list(sample_keys),
                "detail": detail[:500],
            }
        )

    def counted(dataset: str, code: str, evaluated: int, failed: int, detail="", **kw):
        add(
            dataset,
            code,
            _status(RULES[code], failed),
            evaluated,
            failed,
            detail,
            **kw,
        )

    add(
        ALL,
        "SILVER_RUN_EVIDENCE",
        FAIL if run.problem else PASS,
        1,
        1 if run.problem else 0,
        run.problem or f"evaluating Silver run {run.run_id}",
    )

    by_dataset: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for event in evidence.deliveries:
        by_dataset[event["dataset"]].append(event)
    load_types = load_types or {}
    state = evidence.state

    for dataset in ss.DATASET_ORDER:
        if dataset not in params.datasets:
            for code in dataset_rules(dataset):
                add(dataset, code, SKIPPED, detail=f"not part of {params.mode} mode")
            continue

        # Evidence: Bronze delivery and the Silver dataset event of the run.
        problems = delivery_problems(by_dataset.get(dataset, []))
        completed = [
            e for e in by_dataset.get(dataset, []) if e.get("status") == bs.COMPLETED
        ]
        delivery = completed[0] if completed and not problems else None
        events = [
            e
            for e in run.events
            if e.get("dataset") == dataset and e["status"] == ss.COMPLETED
        ]
        counts = None
        if run.problem:
            problems.append("no completed Silver run to evaluate")
        elif len(events) != 1 or events[0].get("received") is None:
            problems.append(
                f"Silver run {run.run_id} has {len(events)} COMPLETED events with "
                "counts for this dataset (expected 1)"
            )
        else:
            counts = events[0]
        add(
            dataset,
            "UPSTREAM_EVIDENCE",
            FAIL if problems else PASS,
            1,
            1 if problems else 0,
            "; ".join(problems) or "Bronze delivery and Silver event completed",
        )

        schema = evidence.schema_problems.get(dataset, [ss.MISSING_TABLE])
        quarantine_schema = evidence.schema_problems.get(
            ss.QUARANTINE_TABLE, [ss.MISSING_TABLE]
        )
        add(
            dataset,
            "SCHEMA_CONTRACT",
            FAIL if schema else PASS,
            len(ss.silver_columns(dataset)),
            len(schema),
            "; ".join(schema) or "Delta table with the expected columns",
        )

        # Accounting (section 19).
        def missing(code: str, why: str, dataset: str = dataset) -> None:
            add(dataset, code, NOT_EVALUATED, detail=f"not evaluated: {why}")

        received = counts["received"] if counts else None
        if counts and delivery and evidence.bronze_rows.get(dataset) is not None:
            manifest = delivery["manifest_row_count"]
            values = {
                "manifest": manifest,
                "bronze load": delivery["loaded_row_count"],
                "bronze rows": evidence.bronze_rows[dataset],
                "silver received": received,
            }
            failed = max(abs((v or 0) - manifest) for v in values.values())
            counted(
                dataset,
                "SOURCE_COUNT_MATCH",
                manifest,
                failed,
                ", ".join(f"{k} {v}" for k, v in values.items()),
            )
        else:
            missing("SOURCE_COUNT_MATCH", "delivery, Bronze rows or Silver counts")

        size = (
            received
            if received is not None
            else (delivery["manifest_row_count"] if delivery else None)
        )
        load_type = load_types.get(dataset, CURRENT_LOAD_TYPE)
        if size is None:
            missing("EMPTY_SNAPSHOT", "no received or manifest count")
        elif size == 0 and load_type == INCREMENTAL:
            counted(dataset, "EMPTY_SNAPSHOT", 0, 0, "zero-change incremental feed")
        else:
            counted(
                dataset,
                "EMPTY_SNAPSHOT",
                size,
                1 if size == 0 else 0,
                f"{load_type} with {size} rows"
                + ("; an empty full snapshot blocks publication" if size == 0 else ""),
            )

        if counts is None:
            for code in (
                "ROW_ACCOUNTING",
                "REJECTION_THRESHOLD",
                "STATE_ROW_COUNT",
                "DUPLICATES_COLLAPSED",
            ):
                missing(code, "no Silver counts for this dataset")
        else:
            total = sum(
                counts[n] for n in ("accepted", "duplicate", "superseded", "rejected")
            )
            counted(
                dataset,
                "ROW_ACCOUNTING",
                received,
                abs(received - total),
                f"received {received} = accepted {counts['accepted']} + duplicate "
                f"{counts['duplicate']} + superseded {counts['superseded']} + "
                f"rejected {counts['rejected']} ({total})",
            )
            rejected = counts["rejected"]
            if received == 0:
                add(
                    dataset,
                    "REJECTION_THRESHOLD",
                    SKIPPED,
                    0,
                    0,
                    "empty source: the threshold applies to nonempty sources",
                )
            else:
                over = rejected * REJECTION_LIMIT[1] > received * REJECTION_LIMIT[0]
                add(
                    dataset,
                    "REJECTION_THRESHOLD",
                    FAIL if over else PASS,
                    received,
                    rejected,
                    f"{rejected} of {received} rejected",
                    measured=rejected / received,
                )
            if state is None or dataset not in state.rows:
                missing("STATE_ROW_COUNT", "Silver table not measured")
            else:
                expected = counts["inserted"] + counts["updated"] + counts["unchanged"]
                stored = state.rows[dataset]
                counted(
                    dataset,
                    "STATE_ROW_COUNT",
                    expected,
                    abs(stored - expected),
                    f"{stored} rows stored; run {run.run_id}: inserted "
                    f"{counts['inserted']} + updated {counts['updated']} + unchanged "
                    f"{counts['unchanged']}",
                )
            counted(
                dataset,
                "DUPLICATES_COLLAPSED",
                received,
                counts["duplicate"],
                f"{counts['duplicate']} exact duplicates collapsed",
            )

        # Quarantine accounting and detected rejection reasons.
        facts = state.quarantine.get(dataset) if state else None
        if counts is None or facts is None or quarantine_schema:
            why = (
                "quarantine_records unavailable"
                if quarantine_schema or facts is None
                else "no Silver counts for this dataset"
            )
            for code in ("QUARANTINE_ACCOUNTING", *QUARANTINE_GROUPS):
                missing(code, why)
        else:
            rejected = counts["rejected"]
            absent = max(0, rejected - facts.rows)
            note = (
                f"; {facts.rows - rejected} more rows from earlier runs of this batch"
                if facts.rows > rejected
                else ""
            )
            counted(
                dataset,
                "QUARANTINE_ACCOUNTING",
                max(rejected, facts.rows),
                absent + facts.incomplete,
                f"rejected {rejected}, quarantined {facts.rows}, incomplete "
                f"{facts.incomplete}{note}",
            )
            for code in QUARANTINE_GROUPS:
                failed, keys = facts.group(code)
                counted(
                    dataset,
                    code,
                    received,
                    failed,
                    ", ".join(QUARANTINE_GROUPS[code]),
                    sample_keys=keys,
                )

        # Rules on the current Silver table.
        for code in state_rules(dataset):
            if code == "REFERENTIAL_INTEGRITY" and dataset in REFERENCE_SKIPPED:
                add(dataset, code, SKIPPED, detail=REFERENCE_SKIPPED[dataset])
                continue
            measure = state.measures.get((dataset, code)) if state else None
            if schema or measure is None:
                missing(code, "Silver table or a table it depends on unavailable")
                continue
            if code == "OWNER_COMPLETENESS":
                _owner_completeness(add, measure)
                continue
            counted(
                dataset,
                code,
                measure.evaluated,
                measure.failed,
                RULES[code].description,
                sample_keys=measure.samples,
            )

    failing = [r for r in rows if blocks(r)]
    blocking = [r for r in rows if r["severity"] == BLOCKING and r["status"] != SKIPPED]
    warned = sum(1 for r in rows if r["status"] == WARN)
    add(
        ALL,
        "QUALITY_GATE",
        FAIL if failing else PASS,
        len(blocking),
        len(failing),
        (
            "blocked by "
            + ", ".join(f"{r['dataset']}.{r['rule_code']}" for r in failing[:10])
            if failing
            else f"all blocking rules passed; {warned} warning(s) for review"
        ),
    )
    return QualityReport(rows, run.run_id)


def _owner_completeness(add: Callable, measure: Measure) -> None:
    """Section 19: owner completeness below 98 % is flagged for review."""
    documents, incomplete = measure.evaluated, measure.failed
    if documents == 0:
        add(
            "documents",
            "OWNER_COMPLETENESS",
            NOT_EVALUATED,
            0,
            0,
            "not evaluated: no current documents",
        )
        return
    complete = documents - incomplete
    low, high = OWNER_COMPLETENESS_MIN
    below = complete * high < documents * low
    add(
        "documents",
        "OWNER_COMPLETENESS",
        WARN if below else PASS,
        documents,
        incomplete,
        f"{complete} of {documents} documents have a recorded, known owner",
        measured=complete / documents,
        sample_keys=measure.samples,
    )


# ---------------------------------------------------------------------------
# Preflight (hard stops: nothing is written when one fails)
# ---------------------------------------------------------------------------


class QualityStore(Protocol):
    """What 03_quality needs from storage. Spark implements it in Databricks."""

    def table_problems(self, name: str, expected: list[tuple[str, str]]) -> list[str]:
        """Problems of an existing table; [MISSING_TABLE] when it does not exist."""
        ...

    def saved_deliveries(self, batch_id: str) -> list[dict[str, Any]]: ...

    def quality_run_ids(self) -> set[str]: ...


@dataclass
class QualityPreflight:
    checks: list[bs.Check] = field(default_factory=list)
    new_table: bool = False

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
    namespace_checks: Callable[[ss.SilverParameters], list[bs.Check]],
    store_factory: Callable[[ss.SilverParameters], QualityStore],
) -> tuple[ss.SilverParameters | None, QualityPreflight]:
    """Checks that must pass before 03_quality can record any result.

    Missing Bronze or Silver evidence is not a preflight failure: it is
    recorded as a blocking result, so the blocked attempt leaves evidence.
    """
    report = QualityPreflight()
    if not report.add(
        "spark.session",
        PASS if spark_available else FAIL,
        "existing notebook session" if spark_available else "no spark session",
    ):
        return None, report
    params, errors = ss.parse_parameters(raw, new_run_id)
    for error in errors:
        report.add("parameters", FAIL, error)
    if params is None:
        return None, report
    report.add(
        "parameters",
        PASS,
        f"catalog {params.catalog}, schemas {params.schemas}, profile "
        f"{params.profile}, batch {params.batch_id}, run {params.run_id}",
    )
    environment = namespace_checks(params)
    report.checks.extend(environment)
    if not report.ok:
        return params, report

    store = store_factory(params)
    for name, table, columns in (
        (bs.DELIVERY_TABLE, params.delivery_table, bs.expected_columns(None)),
        (ss.RUN_TABLE, params.run_table, list(ss.RUN_COLUMNS)),
    ):
        problems = store.table_problems(table, columns)
        if problems == [ss.MISSING_TABLE]:
            report.add("audit.evidence", PASS, "absent: recorded as missing", name)
        elif problems:
            report.add("audit.evidence", FAIL, "; ".join(problems), name)
        else:
            report.add("audit.evidence", PASS, "compatible", name)

    problems = store.table_problems(quality_table(params), list(QUALITY_COLUMNS))
    if problems == [ss.MISSING_TABLE]:
        report.new_table = True
        report.add("audit.quality_table", PASS, "will be created", QUALITY_TABLE)
    elif problems:
        report.add("audit.quality_table", FAIL, "; ".join(problems), QUALITY_TABLE)
    else:
        report.add("audit.quality_table", PASS, "compatible", QUALITY_TABLE)
        if params.run_id in store.quality_run_ids():
            report.add("quality.run_id", FAIL, f"run_id {params.run_id} already used")
    if not report.ok:
        return params, report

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
# Built from the T7 probe batch (synthetic IDs starting with P), then edited
# so that every state rule and quarantine group has at least one failing row.
# It is never written to a table.

PROBE_RUN = "0" * 32


def probe_state() -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    result = ss.run_reference(
        ss.PROBE_INPUTS,
        {},
        [],
        ss.DATASET_ORDER,
        PROBE_RUN,
        datetime(2026, 1, 3, tzinfo=UTC),
    )
    tables = {d: [dict(r) for r in rows] for d, rows in result.tables.items()}

    def first(dataset: str) -> dict[str, Any]:
        return tables[dataset][0]

    # Primary and secondary key duplicates, a missing required value.
    tables["departments"].append(dict(first("departments")))
    copy = dict(first("records"))
    copy["record_id"] = "PQ1"
    tables["records"].append(copy)
    first("employees")["designation"] = None
    # Values outside the allowed lists and out of range.
    first("documents")["document_status"] = "UNKNOWN"
    first("employees")["exit_date"] = date(2000, 1, 1)
    # An owner flag that no longer agrees with the employees.
    valid = next(r for r in tables["documents"] if r["owner_flag"] == ss.VALID)
    valid["owner_flag"] = ss.INACTIVE_OWNER
    # A wrong latest-version flag.
    latest = next(r for r in tables["document_versions"] if r["is_latest_version"])
    latest["is_latest_version"] = False

    quarantine = [dict(q) for q in result.quarantine]
    incomplete = dict(quarantine[0])
    incomplete["source_row_position"] = 999
    incomplete["reason_codes"] = ["NOT_A_REASON"]
    incomplete["original_payload"] = ""
    quarantine.append(incomplete)
    return tables, quarantine
