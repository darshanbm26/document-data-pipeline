"""Cross-system reconciliation rules, upstream gates and a reference engine (T9).

A plain Python module beside ``04_reconcile.py``, following the T6, T7 and T8
layout: ``reconcile_support.py`` holds everything that can be decided without
Spark, and ``reconcile_spark.py`` measures the Delta tables with PySpark in
Databricks.

What 04_reconcile does (architecture sections 5, 16, 20)
--------------------------------------------------------
It compares the Silver state of one batch across systems and reports
disagreements for human review. It never changes a source system, Bronze,
Silver business tables, the quarantine or the T8 results. It writes only:

- ``<silver>.reconciliation_results``: one row per attempt, document and rule
  (``run_id``, ``document_id``, ``rule_code``) with the source values of both
  sides, the detection time and the severity. A document may have several
  distinct issues (one row per rule).
- ``<audit>.reconciliation_runs``: the attempt's run log: ``STARTED``, one
  outcome row per rule, then ``COMPLETED`` or ``BLOCKED`` (or ``FAILED`` when
  a write breaks). A completed attempt with zero findings is therefore
  visible as such, and an attempt that never finished has no ``COMPLETED``.

Preconditions (BLOCKING; checked before any conflict is judged)
---------------------------------------------------------------
- ``SILVER_RUN_EVIDENCE``: the namespace's latest Silver run is a COMPLETED
  run of the requested batch (the same selection as T8).
- ``QUALITY_GATE_EVIDENCE``: the namespace's latest quality attempt evaluated
  exactly that Silver run, for the same batch, profile, variant, mode and
  reporting date, and its ``QUALITY_GATE`` passed with no blocking failure.
  An older passing attempt is never used instead, so stale evidence cannot
  authorize a newer Silver state. Warnings do not block.
- ``SNAPSHOT_ALIGNMENT`` (section 20: "Compare only aligned snapshots. Report
  delayed feeds before judging conflicts"): every compared dataset has one
  completed Bronze delivery, all of them from one extraction and as-of time,
  a nonempty COMPLETED Silver event that matches its manifest, and current
  Silver rows that all belong to this batch.
- ``ONE_CURRENT_RECORD`` (section 20: "after confirming one current record
  per side"): ``document_id`` is unique in documents and in records.

If one fails, the attempt is recorded as ``BLOCKED`` with every finding rule
``NOT_EVALUATED``, no finding is written, and the notebook raises.

Finding rules (WARNING: reported for review, never blocking)
------------------------------------------------------------
DMS owns lifecycle status, RMS owns archival and retention, WMS owns approval
events (section 5). When two systems disagree both values are kept.

- ``ARCHIVE_CONFLICT``: DMS ACTIVE and RMS ARCHIVED, or DMS ARCHIVED and RMS
  ACTIVE. DMS EXPIRED with RMS ARCHIVED is compatible.
- ``MISSING_RMS``: an ACTIVE, ARCHIVED or EXPIRED document without a
  registration in the complete records snapshot. DRAFT and PENDING documents
  may be unregistered (registration optional: no finding).
- ``QUARANTINED_RMS``: as MISSING_RMS, but the batch did deliver a
  registration for the document and Silver quarantined it. Reported
  separately from an absent row (section 20); the quarantine row is only
  referenced, never changed.
- ``MISSING_DMS``: a current RMS record whose document is not in DMS.
- ``QUARANTINED_DMS``: as MISSING_DMS, but the document was delivered and
  quarantined.
- ``VERSION_MISMATCH``: ``current_version`` differs from the highest valid
  (Silver) version number of the document, or the document has no valid
  version. A gap below the highest version is not a mismatch (T7/T8 flag it).
- ``INVALID_SEQUENCE``: a decision (APPROVED or REJECTED) that has no earlier
  SUBMITTED in the same document and workflow, comes after an earlier
  decision in that workflow, or has no workflow at all. A resubmission uses a
  new workflow ID (section 3), so a submission in another workflow never
  pairs with a decision. Events are ordered by ``activity_timestamp`` and then
  ``activity_id``, so equal timestamps order deterministically.

Two engines
-----------
``measure`` below computes the facts (counts and findings) from Python rows
for local tests; ``reconcile_spark.measure`` computes the same facts with
DataFrame joins and windows. In Databricks the notebook runs both on the
synthetic ``probe_state`` and stops before writing if they differ.
"""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol

try:  # Databricks: the modules sit beside the notebook, as in T6 to T8.
    import bronze_support as bs
    import quality_support as qs
    import silver_support as ss
except ModuleNotFoundError:  # Local pytest imports the repository package.
    from notebooks import bronze_support as bs
    from notebooks import quality_support as qs
    from notebooks import silver_support as ss

# ---------------------------------------------------------------------------
# Names, statuses and severities
# ---------------------------------------------------------------------------

RESULTS_TABLE = "reconciliation_results"
RUNS_TABLE = "reconciliation_runs"
ALL = "ALL"

PASS, FAIL, SKIPPED = qs.PASS, qs.FAIL, qs.SKIPPED
WARN, NOT_EVALUATED = qs.WARN, qs.NOT_EVALUATED
BLOCKING, WARNING = qs.BLOCKING, qs.WARNING

# Attempt statuses in the run log (rule_code ALL).
STARTED, COMPLETED, BLOCKED, FAILED = "STARTED", "COMPLETED", "BLOCKED", "FAILED"

# Section 20 lifecycle decisions.
REQUIRED_REGISTRATION = ("ACTIVE", "ARCHIVED", "EXPIRED")
OPTIONAL_REGISTRATION = ("DRAFT", "PENDING")
ARCHIVE_CONFLICTS = (("ACTIVE", "ARCHIVED"), ("ARCHIVED", "ACTIVE"))
COMPATIBLE_ARCHIVE = ("EXPIRED", "ARCHIVED")

# WMS event types (data_generator/wms.py; Silver upper-cases activity_type).
SUBMITTED = "SUBMITTED"
DECISIONS = ("APPROVED", "REJECTED")

# Notes counted for the run log detail; they are not findings.
OPTIONAL_ABSENT = "OPTIONAL_REGISTRATION_ABSENT"
COMPATIBLE_PAIRS = "COMPATIBLE_EXPIRED_ARCHIVED"


class ReconcileError(Exception):
    """A problem that stops 04_reconcile (before writing, or a failed write)."""


class ReconciliationBlocked(ReconcileError):
    """Raised after the run log records a BLOCKED attempt."""


# ---------------------------------------------------------------------------
# Rule catalogue
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Rule:
    code: str
    category: str
    severity: str
    description: str
    datasets: tuple[str, ...] = ()  # Silver datasets the rule compares


DMS_RMS = ("documents", "records")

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
        "SNAPSHOT_ALIGNMENT",
        "ALIGNMENT",
        BLOCKING,
        "Compared datasets are complete deliveries of one aligned snapshot",
    ),
    Rule(
        "ONE_CURRENT_RECORD",
        "ALIGNMENT",
        BLOCKING,
        "One current DMS document and at most one RMS record per document_id",
        DMS_RMS,
    ),
    Rule(
        "ARCHIVE_CONFLICT",
        "DMS_RMS",
        WARNING,
        "DMS ACTIVE with RMS ARCHIVED, or DMS ARCHIVED with RMS ACTIVE",
        DMS_RMS,
    ),
    Rule(
        "MISSING_RMS",
        "DMS_RMS",
        WARNING,
        "ACTIVE, ARCHIVED or EXPIRED document without an RMS registration",
        DMS_RMS,
    ),
    Rule(
        "QUARANTINED_RMS",
        "DMS_RMS",
        WARNING,
        "Required RMS registration delivered but quarantined by Silver",
        DMS_RMS,
    ),
    Rule(
        "MISSING_DMS",
        "DMS_RMS",
        WARNING,
        "RMS record whose document is not in DMS",
        DMS_RMS,
    ),
    Rule(
        "QUARANTINED_DMS",
        "DMS_RMS",
        WARNING,
        "RMS record whose DMS document was delivered but quarantined",
        DMS_RMS,
    ),
    Rule(
        "VERSION_MISMATCH",
        "VERSIONS",
        WARNING,
        "current_version differs from the highest valid version number",
        ("documents", "document_versions"),
    ),
    Rule(
        "INVALID_SEQUENCE",
        "WORKFLOW",
        WARNING,
        "Decision without an earlier submission in the same workflow",
        ("document_activities",),
    ),
)
RULES: dict[str, Rule] = {rule.code: rule for rule in _RULES}
PRECONDITIONS = tuple(r.code for r in _RULES if r.severity == BLOCKING)
FINDING_RULES = tuple(r.code for r in _RULES if r.severity == WARNING)


def active_rules(params: ss.SilverParameters) -> tuple[str, ...]:
    """Finding rules whose datasets are all part of the profile's mode."""
    return tuple(
        code
        for code in FINDING_RULES
        if set(RULES[code].datasets) <= set(params.datasets)
    )


def compared_datasets(params: ss.SilverParameters) -> tuple[str, ...]:
    """Silver datasets read by the active rules, in dependency order."""
    used = {d for code in active_rules(params) for d in RULES[code].datasets}
    return tuple(d for d in ss.DATASET_ORDER if d in used)


# ---------------------------------------------------------------------------
# Table layouts
# ---------------------------------------------------------------------------

_IDENTITY: tuple[tuple[str, str], ...] = (
    ("run_id", "string"),
    ("silver_run_id", "string"),
    ("quality_run_id", "string"),
    ("batch_id", "string"),
    ("profile", "string"),
    ("variant", "string"),
    ("mode", "string"),
    ("silver_namespace", "string"),
    ("reporting_date", "date"),
)

# Structured values of one finding: what both engines produce.
FINDING_COLUMNS: tuple[tuple[str, str], ...] = (
    ("document_id", "string"),
    ("rule_code", "string"),
    ("record_id", "string"),
    ("dms_document_status", "string"),
    ("rms_archive_status", "string"),
    ("dms_current_version", "int"),
    ("max_version_number", "int"),
    ("workflow_ids", "array<string>"),
    ("activity_ids", "array<string>"),
    ("counterpart_dataset", "string"),
    ("counterpart_keys", "array<string>"),
    ("counterpart_reasons", "array<string>"),
)
FINDING_FIELDS = tuple(name for name, _ in FINDING_COLUMNS)
ARRAY_FIELDS = tuple(n for n, kind in FINDING_COLUMNS if kind == "array<string>")

RESULT_COLUMNS: tuple[tuple[str, str], ...] = (
    *_IDENTITY,
    *FINDING_COLUMNS,
    ("category", "string"),
    ("severity", "string"),
    ("detail", "string"),
    ("detected_utc", "timestamp"),
)
# Section 20: issues are stored by run, document and rule.
RESULT_KEY = ("run_id", "document_id", "rule_code")

RUN_COLUMNS: tuple[tuple[str, str], ...] = (
    *_IDENTITY,
    ("rule_code", "string"),
    ("category", "string"),
    ("severity", "string"),
    ("status", "string"),
    ("evaluated", "bigint"),
    ("issues", "bigint"),
    ("detail", "string"),
    ("event_utc", "timestamp"),
)
# One event per attempt, rule and status (STARTED and COMPLETED share ALL).
RUN_KEY = ("run_id", "rule_code", "status")

# Columns of data_quality_results that 04_reconcile reads (T8 contract).
QUALITY_FIELDS = (
    "run_id",
    "silver_run_id",
    "batch_id",
    "profile",
    "variant",
    "mode",
    "reporting_date",
    "rule_code",
    "severity",
    "status",
    "evaluated_utc",
)


def results_table(params: ss.SilverParameters) -> str:
    """In the Silver namespace (section 20: silver.reconciliation_results)."""
    return params.silver_table(RESULTS_TABLE)


def runs_table(params: ss.SilverParameters) -> str:
    return bs.quote_name(
        params.catalog, params.schemas["audit"], params.table_prefix + RUNS_TABLE
    )


# ---------------------------------------------------------------------------
# Facts (what both engines produce)
# ---------------------------------------------------------------------------


@dataclass
class ReconcileFacts:
    """Measured on the compared Silver tables and the batch's quarantine."""

    foreign: dict[str, qs.Measure] = field(default_factory=dict)  # other batches
    keys: dict[str, qs.Measure] = field(default_factory=dict)  # document_id
    evaluated: dict[str, int] = field(default_factory=dict)  # per finding rule
    notes: dict[str, int] = field(default_factory=dict)
    findings: list[dict[str, Any]] = field(default_factory=list)


def finding(rule: str, document_id: str | None, **values: Any) -> dict[str, Any]:
    """One finding with every structured field; arrays are never NULL."""
    row: dict[str, Any] = {name: None for name in FINDING_FIELDS}
    row.update({name: [] for name in ARRAY_FIELDS})
    row.update(document_id=document_id, rule_code=rule, **values)
    return row


def sort_findings(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(rows, key=lambda r: (r["rule_code"], r["document_id"] or ""))


def payload_document_id(row: Mapping[str, Any]) -> str | None:
    """document_id of a quarantined row, read from its original payload.

    CSV and Parquet payloads are JSON objects of the source fields; a JSON
    Lines payload is the original line. The value is trimmed as Silver trims
    it. ``reconcile_spark`` uses ``get_json_object`` and the same trim.
    """
    try:
        payload = json.loads(row.get("original_payload") or "")
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    return ss.clean_text(bs.json_text(payload.get("document_id")))


def counterparts(
    quarantine: Sequence[Mapping[str, Any]], batch_id: str
) -> dict[tuple[str, str], tuple[list[str], list[str]]]:
    """(dataset, document_id) -> (quarantine keys, reason codes) of this batch."""
    keys: dict[tuple[str, str], set[str]] = defaultdict(set)
    reasons: dict[tuple[str, str], set[str]] = defaultdict(set)
    for row in quarantine:
        if row["batch_id"] != batch_id or row["dataset"] not in DMS_RMS:
            continue
        document_id = payload_document_id(row)
        if document_id is None:
            continue
        keys[row["dataset"], document_id].add(qs.quarantine_sample(row))
        reasons[row["dataset"], document_id].update(row.get("reason_codes") or [])
    return {k: (sorted(keys[k]), sorted(reasons[k])) for k in keys}


def measure(
    tables: Mapping[str, Sequence[Mapping[str, Any]]],
    quarantine: Sequence[Mapping[str, Any]],
    batch_id: str,
) -> ReconcileFacts:
    """Reference engine: the facts of every rule whose datasets are in ``tables``.

    ``tables`` holds the compared Silver tables; ``quarantine`` the
    quarantine rows (only this batch's rows are used).
    """
    facts = ReconcileFacts()
    for dataset, rows in tables.items():
        key = list(ss.DATASETS[dataset].key)
        facts.foreign[dataset] = qs._row_measure(
            rows, key, lambda r: r["batch_id"] != batch_id
        )
    found: list[dict[str, Any]] = []
    if all(d in tables for d in DMS_RMS):
        documents, records = tables["documents"], tables["records"]
        for dataset in DMS_RMS:
            facts.keys[dataset] = qs._group_measure(tables[dataset], ["document_id"])
        found += _dms_rms(facts, documents, records, counterparts(quarantine, batch_id))
    if "documents" in tables and "document_versions" in tables:
        found += _versions(facts, tables["documents"], tables["document_versions"])
    if "document_activities" in tables:
        found += _sequences(facts, tables["document_activities"])
    facts.findings = sort_findings(found)
    return facts


def _dms_rms(facts: ReconcileFacts, documents, records, quarantined) -> list[dict]:
    by_document = {r["document_id"]: r for r in records if r["document_id"]}
    dms_ids = {d["document_id"] for d in documents}
    found: list[dict[str, Any]] = []
    pairs = compatible = optional = 0
    for doc in documents:
        status, record = doc["document_status"], by_document.get(doc["document_id"])
        if record is not None:
            pairs += 1
            archive = record["archive_status"]
            compatible += (status, archive) == COMPATIBLE_ARCHIVE
            if (status, archive) in ARCHIVE_CONFLICTS:
                found.append(
                    finding(
                        "ARCHIVE_CONFLICT",
                        doc["document_id"],
                        record_id=record["record_id"],
                        dms_document_status=status,
                        rms_archive_status=archive,
                    )
                )
        elif status in OPTIONAL_REGISTRATION:
            optional += 1
        elif status in REQUIRED_REGISTRATION:
            held = quarantined.get(("records", doc["document_id"]))
            found.append(_absent("RMS", doc["document_id"], held, status=status))
    for record in records:
        if record["document_id"] is None or record["document_id"] in dms_ids:
            continue
        held = quarantined.get(("documents", record["document_id"]))
        found.append(_absent("DMS", record["document_id"], held, record=record))
    required = sum(
        1 for d in documents if d["document_status"] in REQUIRED_REGISTRATION
    )
    facts.evaluated.update(
        ARCHIVE_CONFLICT=pairs,
        MISSING_RMS=required,
        QUARANTINED_RMS=required,
        MISSING_DMS=len(records),
        QUARANTINED_DMS=len(records),
    )
    facts.notes.update({OPTIONAL_ABSENT: optional, COMPATIBLE_PAIRS: compatible})
    return found


def _absent(side: str, document_id, held, status=None, record=None) -> dict:
    """MISSING_<side>, or QUARANTINED_<side> when the counterpart was rejected."""
    values: dict[str, Any] = {}
    if record is not None:
        values = {
            "record_id": record["record_id"],
            "rms_archive_status": record["archive_status"],
        }
    else:
        values = {"dms_document_status": status}
    if held is None:
        return finding(f"MISSING_{side}", document_id, **values)
    keys, reasons = held
    dataset = "records" if side == "RMS" else "documents"
    return finding(
        f"QUARANTINED_{side}",
        document_id,
        counterpart_dataset=dataset,
        counterpart_keys=keys,
        counterpart_reasons=reasons,
        **values,
    )


def _versions(facts: ReconcileFacts, documents, versions) -> list[dict]:
    highest: dict[str, int] = {}
    for v in versions:
        document_id, number = v["document_id"], v["version_number"]
        if document_id is not None and number is not None:
            highest[document_id] = max(number, highest.get(document_id, number))
    facts.evaluated["VERSION_MISMATCH"] = len(documents)
    return [
        finding(
            "VERSION_MISMATCH",
            d["document_id"],
            dms_current_version=d["current_version"],
            max_version_number=highest.get(d["document_id"]),
        )
        for d in documents
        if highest.get(d["document_id"]) != d["current_version"]
    ]


def _sequences(facts: ReconcileFacts, activities) -> list[dict]:
    """Decisions without an earlier submission in the same document and workflow."""
    ordered = sorted(
        activities, key=lambda a: (a["activity_timestamp"], a["activity_id"])
    )
    submitted: dict[tuple, int] = defaultdict(int)
    decided: dict[tuple, int] = defaultdict(int)
    invalid: dict[str, tuple[set[str], set[str]]] = defaultdict(lambda: (set(), set()))
    decisions = 0
    for a in ordered:
        kind, workflow = a["activity_type"], a["workflow_id"]
        group = (a["document_id"], workflow)
        if kind == SUBMITTED:
            submitted[group] += 1
        elif kind in DECISIONS:
            decisions += 1
            if workflow is None or not submitted[group] or decided[group]:
                workflows, events = invalid[a["document_id"]]
                if workflow is not None:
                    workflows.add(workflow)
                events.add(a["activity_id"])
            decided[group] += 1
    facts.evaluated["INVALID_SEQUENCE"] = decisions
    return [
        finding(
            "INVALID_SEQUENCE",
            document_id,
            workflow_ids=sorted(workflows),
            activity_ids=sorted(events),
        )
        for document_id, (workflows, events) in invalid.items()
    ]


# ---------------------------------------------------------------------------
# Upstream evidence: Silver run, quality gate and delivery alignment
# ---------------------------------------------------------------------------


@dataclass
class ReconcileEvidence:
    """Everything the decisions need, gathered read only by the store."""

    deliveries: list[dict[str, Any]]  # bronze_deliveries rows of this batch
    silver_events: list[dict[str, Any]]  # silver_runs rows of this namespace
    quality_rows: list[dict[str, Any]] | None  # QUALITY_FIELDS; None: no table
    schema_problems: dict[str, list[str]]  # compared datasets and quarantine


@dataclass(frozen=True)
class QualityAttempt:
    run_id: str | None
    problem: str = ""
    warnings: int = 0


def select_quality_attempt(
    rows: Sequence[Mapping[str, Any]] | None,
    silver_run: qs.SilverRun,
    params: ss.SilverParameters,
    variant: str | None,
) -> QualityAttempt:
    """The namespace's latest quality attempt, which must authorize this state.

    ``rows`` are the data_quality_results rows of the namespace. The latest
    attempt (by its latest ``evaluated_utc``, then ``run_id``) is the only one
    considered: if it failed or evaluated another Silver run, an earlier
    passing attempt is not used instead.
    """
    if rows is None:
        return QualityAttempt(None, "data_quality_results not found; run 03_quality")
    if silver_run.problem:
        return QualityAttempt(None, "no completed Silver run to match it against")
    if not rows:
        return QualityAttempt(
            None, f"no quality attempt in {params.namespace}; run 03_quality"
        )
    latest: dict[str, tuple] = {}
    for r in rows:
        mark = (r["evaluated_utc"], r["run_id"])
        latest[r["run_id"]] = max(mark, latest.get(r["run_id"], mark))
    run_id = max(latest.values())[1]
    mine = [r for r in rows if r["run_id"] == run_id]
    gates = [r for r in mine if r["rule_code"] == "QUALITY_GATE"]

    def fail(why: str) -> QualityAttempt:
        return QualityAttempt(run_id, f"latest quality attempt {run_id}: {why}")

    if len(gates) != 1:
        return fail(f"{len(gates)} QUALITY_GATE rows (expected 1); rerun 03_quality")
    fields = ("silver_run_id", "batch_id", "profile", "variant", "mode")
    values = {n: {r[n] for r in mine} for n in (*fields, "reporting_date")}
    if any(len(v) != 1 for v in values.values()):
        return fail("rows disagree on their Silver run, batch or identity")
    one = {n: next(iter(v)) for n, v in values.items()}
    if one["silver_run_id"] != silver_run.run_id:
        return fail(
            f"evaluated Silver run {one['silver_run_id']}, but the latest Silver run "
            f"is {silver_run.run_id}; stale evidence cannot authorize a newer state, "
            "so run 03_quality first"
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
    blocking = [r for r in mine if qs.blocks(r)]
    if gates[0]["status"] != PASS or blocking:
        return fail(
            f"quality gate {gates[0]['status']} with {len(blocking)} blocking "
            "failure(s); earlier attempts are not used: fix and rerun 03_quality"
        )
    warnings = sum(1 for r in mine if r["status"] == WARN)
    return QualityAttempt(run_id, "", warnings)


@dataclass(frozen=True)
class Upstream:
    silver_run: qs.SilverRun
    quality: QualityAttempt
    identity: dict[str, Any]
    alignment: tuple[str, ...]  # problems found without reading Silver rows

    @property
    def ok(self) -> bool:
        return not (self.silver_run.problem or self.quality.problem or self.alignment)


def delivery_alignment(
    params: ss.SilverParameters, ev: ReconcileEvidence, run: qs.SilverRun
) -> list[str]:
    """Incomplete, delayed or incompatible deliveries of the compared datasets."""
    problems: list[str] = []
    datasets = compared_datasets(params)
    by_dataset: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for event in ev.deliveries:
        by_dataset[event["dataset"]].append(event)
    snapshots: dict[tuple, list[str]] = defaultdict(list)
    for dataset in datasets:
        found = qs.delivery_problems(by_dataset.get(dataset, []))
        if found:
            problems += [f"{dataset}: {p}" for p in found]
            continue
        delivery = next(
            e for e in by_dataset[dataset] if e.get("status") == bs.COMPLETED
        )
        snapshot = (delivery["extraction_run_id"], delivery["as_of_utc"])
        snapshots[snapshot].append(dataset)
        schema = ev.schema_problems.get(dataset, [ss.MISSING_TABLE])
        if schema:
            problems.append(f"{dataset}: Silver table {'; '.join(schema)}")
        if run.problem:
            continue
        events = [
            e
            for e in run.events
            if e.get("dataset") == dataset and e["status"] == ss.COMPLETED
        ]
        if len(events) != 1 or events[0].get("received") is None:
            problems.append(
                f"{dataset}: Silver run {run.run_id} has {len(events)} COMPLETED "
                "events with counts (expected 1)"
            )
        elif events[0]["received"] == 0:
            problems.append(
                f"{dataset}: empty full snapshot; a complete feed is required "
                "before absences can be judged"
            )
        elif events[0]["received"] != delivery["manifest_row_count"]:
            problems.append(
                f"{dataset}: Silver received {events[0]['received']} of "
                f"{delivery['manifest_row_count']} delivered rows"
            )
    if len(snapshots) > 1:
        parts = "; ".join(
            f"{', '.join(names)} as of {as_of} (extraction {run_id})"
            for (run_id, as_of), names in sorted(snapshots.items(), key=str)
        )
        problems.append(f"deliveries are not one snapshot (delayed feed?): {parts}")
    if datasets and set(DMS_RMS) <= set(datasets):
        schema = ev.schema_problems.get(ss.QUARANTINE_TABLE, [ss.MISSING_TABLE])
        if schema:
            problems.append(
                f"quarantine_records {'; '.join(schema)}: quarantined counterparts "
                "cannot be told from absent rows"
            )
    return problems


def check_upstream(params: ss.SilverParameters, ev: ReconcileEvidence) -> Upstream:
    """Decisions that need no Silver rows: run, quality gate, deliveries."""
    run = qs.select_silver_run(ev.silver_events, params.batch_id)
    identity = qs.batch_identity(ev.deliveries, run)
    quality = select_quality_attempt(ev.quality_rows, run, params, identity["variant"])
    alignment = tuple(delivery_alignment(params, ev, run))
    return Upstream(run, quality, identity, alignment)


# ---------------------------------------------------------------------------
# Evaluation: run log rows and result rows
# ---------------------------------------------------------------------------


@dataclass
class ReconcileReport:
    base: dict[str, Any]
    rule_rows: list[dict[str, Any]]
    findings: list[dict[str, Any]]
    status: str  # COMPLETED or BLOCKED
    detail: str
    detected_utc: datetime

    def event(self, status: str, event_utc: datetime, detail: str = "") -> dict:
        """An attempt-level run log row (rule_code ALL)."""
        return run_row(self.base, ALL, status, event_utc, detail=detail)

    def blocking(self) -> list[dict[str, Any]]:
        return [
            r
            for r in self.rule_rows
            if r["severity"] == BLOCKING and r["status"] in (FAIL, NOT_EVALUATED)
        ]

    def summary_rows(self) -> list[dict[str, Any]]:
        names = ("rule_code", "severity", "status", "evaluated", "issues")
        return [
            {n: r[n] for n in names} | {"detail": (r["detail"] or "")[:90]}
            for r in self.rule_rows
        ]

    def finding_rows(self, limit: int = 50) -> list[dict[str, Any]]:
        names = ("rule_code", "document_id", "detail")
        return [{n: r[n] for n in names} for r in self.findings[:limit]]


def run_row(
    base: Mapping[str, Any],
    rule_code: str,
    status: str,
    event_utc: datetime,
    evaluated: int | None = None,
    issues: int | None = None,
    detail: str = "",
) -> dict[str, Any]:
    rule = RULES.get(rule_code)
    return {
        **base,
        "rule_code": rule_code,
        "category": rule.category if rule else "RUN",
        "severity": rule.severity if rule else None,
        "status": status,
        "evaluated": evaluated,
        "issues": issues,
        "detail": detail[:500],
        "event_utc": event_utc,
    }


def describe(row: Mapping[str, Any]) -> str:
    """Human-readable detail of one finding, from its structured values."""
    rule = row["rule_code"]
    keys = ", ".join(row["counterpart_keys"])
    reasons = ", ".join(row["counterpart_reasons"])
    if rule == "ARCHIVE_CONFLICT":
        return (
            f"DMS {row['dms_document_status']} but RMS {row['rms_archive_status']} "
            f"(record {row['record_id']}); DMS owns lifecycle, RMS owns archival: "
            "both values kept"
        )
    if rule == "MISSING_RMS":
        return (
            f"DMS {row['dms_document_status']} document requires an RMS registration; "
            "none in the complete records snapshot"
        )
    if rule == "QUARANTINED_RMS":
        return (
            f"DMS {row['dms_document_status']} document: its RMS registration {keys} "
            f"was delivered but quarantined ({reasons}), so it is not absent from RMS"
        )
    if rule == "MISSING_DMS":
        return (
            f"RMS record {row['record_id']} ({row['rms_archive_status']}) has no "
            "DMS document"
        )
    if rule == "QUARANTINED_DMS":
        return (
            f"RMS record {row['record_id']}: its DMS document {keys} was delivered "
            f"but quarantined ({reasons})"
        )
    if rule == "VERSION_MISMATCH":
        highest = row["max_version_number"]
        return f"current_version {row['dms_current_version']}, " + (
            "no valid version history"
            if highest is None
            else f"highest valid version {highest}"
        )
    return (
        f"{len(row['activity_ids'])} decision event(s) "
        f"({', '.join(row['activity_ids'])}) without an earlier submission, or "
        "after an earlier decision, in the same document and workflow"
    )


def evaluate(
    params: ss.SilverParameters,
    upstream: Upstream,
    facts: ReconcileFacts | None,
    detected_utc: datetime,
) -> ReconcileReport:
    """Rule outcomes for the run log and, when not blocked, the findings.

    ``facts`` is None when ``upstream`` is not ok: the Silver rows are then
    not read, because conflicts are never judged on an unverified state.
    """
    base = {
        "run_id": params.run_id,
        "silver_run_id": upstream.silver_run.run_id,
        "quality_run_id": upstream.quality.run_id,
        "batch_id": params.batch_id,
        **upstream.identity,
        "silver_namespace": params.namespace,
        "reporting_date": params.reporting_date,
    }
    rows: list[dict[str, Any]] = []

    def add(code, status, evaluated=None, issues=None, detail="") -> None:
        rows.append(
            run_row(base, code, status, detected_utc, evaluated, issues, detail)
        )

    run = upstream.silver_run
    add(
        "SILVER_RUN_EVIDENCE",
        FAIL if run.problem else PASS,
        1,
        1 if run.problem else 0,
        run.problem or f"Silver run {run.run_id}",
    )
    quality = upstream.quality
    if run.problem and not quality.run_id:
        add("QUALITY_GATE_EVIDENCE", NOT_EVALUATED, detail=quality.problem)
    else:
        add(
            "QUALITY_GATE_EVIDENCE",
            FAIL if quality.problem else PASS,
            1,
            1 if quality.problem else 0,
            quality.problem
            or f"quality run {quality.run_id} passed for Silver run {run.run_id}; "
            f"{quality.warnings} warning(s) do not block",
        )

    datasets = compared_datasets(params)
    active = active_rules(params)
    not_mode = f"not part of {params.mode} mode"
    alignment = list(upstream.alignment)
    if facts is not None:
        for dataset in datasets:
            m = facts.foreign.get(dataset)
            if m is None:
                alignment.append(f"{dataset}: Silver table not measured")
            elif m.failed:
                alignment.append(
                    f"{dataset}: {m.failed} current rows come from another delivery "
                    f"(e.g. {', '.join(m.samples)}), so the state is not one "
                    f"snapshot of batch {params.batch_id}"
                )
    if not datasets:
        add("SNAPSHOT_ALIGNMENT", SKIPPED, detail=f"no compared datasets: {not_mode}")
    elif alignment:
        add(
            "SNAPSHOT_ALIGNMENT",
            FAIL,
            len(datasets),
            len(alignment),
            "; ".join(alignment),
        )
    elif facts is None:
        add("SNAPSHOT_ALIGNMENT", NOT_EVALUATED, detail="upstream evidence failed")
    else:
        add(
            "SNAPSHOT_ALIGNMENT",
            PASS,
            len(datasets),
            0,
            f"{', '.join(datasets)}: one complete snapshot of batch {params.batch_id}",
        )

    if "ARCHIVE_CONFLICT" not in active:
        add("ONE_CURRENT_RECORD", SKIPPED, detail=not_mode)
    elif facts is None or not facts.keys:
        add("ONE_CURRENT_RECORD", NOT_EVALUATED, detail="upstream evidence failed")
    else:
        repeated = {d: m for d, m in facts.keys.items() if m.failed}
        add(
            "ONE_CURRENT_RECORD",
            FAIL if repeated else PASS,
            sum(m.evaluated for m in facts.keys.values()),
            sum(m.failed for m in repeated.values()),
            "; ".join(
                f"{d}: {m.failed} rows share a document_id ({', '.join(m.samples)})"
                for d, m in repeated.items()
            )
            or "one current row per document_id on each side",
        )

    blocked = [
        r
        for r in rows
        if r["severity"] == BLOCKING and r["status"] in (FAIL, NOT_EVALUATED)
    ]
    findings: list[dict[str, Any]] = []
    by_rule: dict[str, list[dict[str, Any]]] = defaultdict(list)
    if not blocked and facts is not None:
        for f in facts.findings:
            by_rule[f["rule_code"]].append(f)
    for code in FINDING_RULES:
        if code not in active:
            add(code, SKIPPED, detail=not_mode)
        elif blocked or facts is None:
            add(code, NOT_EVALUATED, detail="blocked by a failed precondition")
        else:
            hits = by_rule.get(code, [])
            add(
                code,
                WARN if hits else PASS,
                facts.evaluated.get(code, 0),
                len(hits),
                _rule_detail(code, hits, facts),
            )
            findings += hits

    result = [
        {
            **base,
            **f,
            "category": RULES[f["rule_code"]].category,
            "severity": RULES[f["rule_code"]].severity,
            "detail": describe(f)[:500],
            "detected_utc": detected_utc,
        }
        for f in sort_findings(findings)
    ]
    keys = [tuple(r[k] for k in RESULT_KEY) for r in result]
    if len(set(keys)) != len(keys):
        raise ReconcileError("duplicate (run_id, document_id, rule_code) findings")
    if blocked:
        status = BLOCKED
        detail = "blocked by " + ", ".join(r["rule_code"] for r in blocked)
    else:
        status = COMPLETED
        documents = len({r["document_id"] for r in result})
        detail = f"{len(result)} finding(s) for {documents} document(s)"
    return ReconcileReport(base, rows, result, status, detail, detected_utc)


def _rule_detail(code: str, hits: list[dict], facts: ReconcileFacts) -> str:
    text = RULES[code].description
    if code == "MISSING_RMS":
        text += (
            f"; {facts.notes.get(OPTIONAL_ABSENT, 0)} DRAFT or PENDING document(s) "
            "without registration (optional)"
        )
    if code == "ARCHIVE_CONFLICT":
        text += f"; {facts.notes.get(COMPATIBLE_PAIRS, 0)} compatible EXPIRED/ARCHIVED"
    if hits:
        text += "; " + ", ".join(sorted(h["document_id"] for h in hits)[:5])
    return text


# ---------------------------------------------------------------------------
# Preflight (hard stops: nothing is written when one fails)
# ---------------------------------------------------------------------------


class ReconcileStore(Protocol):
    """What preflight needs from storage. Spark implements it in Databricks."""

    def table_problems(self, name: str, expected: list[tuple[str, str]]) -> list[str]:
        """Problems of an existing table; [MISSING_TABLE] when it does not exist."""
        ...

    def saved_deliveries(self, batch_id: str) -> list[dict[str, Any]]: ...

    def reconcile_run_ids(self) -> set[str]: ...


@dataclass
class ReconcilePreflight:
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


def quality_columns() -> list[tuple[str, str]]:
    return list(qs.QUALITY_COLUMNS)


def run_preflight(
    raw: Mapping[str, str],
    spark_available: bool,
    new_run_id: Callable[[], str],
    namespace_checks: Callable[[ss.SilverParameters], list[bs.Check]],
    store_factory: Callable[[ss.SilverParameters], ReconcileStore],
) -> tuple[ss.SilverParameters | None, ReconcilePreflight]:
    """Checks that must pass before 04_reconcile records anything.

    Missing upstream evidence (no Silver run, no quality attempt) is not a
    preflight failure: it is recorded as a BLOCKED attempt, with the reason.
    """
    report = ReconcilePreflight()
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
    report.checks.extend(namespace_checks(params))
    if not report.ok:
        return params, report

    store = store_factory(params)
    for name, table, columns in (
        (bs.DELIVERY_TABLE, params.delivery_table, bs.expected_columns(None)),
        (ss.RUN_TABLE, params.run_table, list(ss.RUN_COLUMNS)),
        (qs.QUALITY_TABLE, qs.quality_table(params), quality_columns()),
    ):
        problems = store.table_problems(table, columns)
        if problems == [ss.MISSING_TABLE]:
            report.add("audit.evidence", PASS, "absent: recorded as missing", name)
        elif problems:
            report.add("audit.evidence", FAIL, "; ".join(problems), name)
        else:
            report.add("audit.evidence", PASS, "compatible", name)

    for name, table, columns in (
        (RESULTS_TABLE, results_table(params), list(RESULT_COLUMNS)),
        (RUNS_TABLE, runs_table(params), list(RUN_COLUMNS)),
    ):
        problems = store.table_problems(table, columns)
        if problems == [ss.MISSING_TABLE]:
            report.new_tables.append(name)
            report.add("reconcile.table", PASS, f"{table} will be created", name)
        elif problems:
            report.add("reconcile.table", FAIL, "; ".join(problems), name)
        else:
            report.add("reconcile.table", PASS, f"{table} is compatible", name)
    if not report.ok:
        return params, report
    if RUNS_TABLE not in report.new_tables and params.run_id in (
        store.reconcile_run_ids()
    ):
        report.add("reconcile.run_id", FAIL, f"run_id {params.run_id} already used")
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
# Made-up rows (IDs start with P) in which every finding rule fires and every
# compatible or optional case appears at least once. They go through the T7
# reference engine, so they have the real Silver layout and quarantine rows.
# They are not fixture answers and are never written to a table.

PROBE_RUN = "0" * 32
OTHER_BATCH = "probe-older-batch"


def _at(minute: int) -> str:
    return f"2026-01-01T00:{minute:02d}:00.000000Z"


def probe_inputs() -> dict[str, list[dict[str, Any]]]:
    d, r, v, a = ss._doc, ss._rec, ss._ver, ss._act
    documents = [
        d("PK01"),  # aligned: ACTIVE / ACTIVE, version 1, a valid workflow
        d("PK02"),  # ACTIVE / ARCHIVED, and an approval without submission
        d("PK03", document_status="ARCHIVED"),  # ARCHIVED / ACTIVE
        d("PK04", document_status="EXPIRED"),  # EXPIRED / ARCHIVED: compatible
        d("PK05"),  # no registration: MISSING_RMS
        d("PK06", document_status="DRAFT"),  # no registration: optional
        d("PK07", document_status="PENDING"),  # no registration: optional
        d("PK08"),  # registration quarantined (invalid date): QUARANTINED_RMS
        d("PK09", document_status="RETIRED"),  # quarantined: QUARANTINED_DMS
        d("PK10", current_version=3),  # versions 1, 2: VERSION_MISMATCH
        d("PK11", current_version=3),  # versions 1, 3: gap, no mismatch
        d("PK12"),  # no version at all: VERSION_MISMATCH
    ]
    records = [
        r("PR01", "PK01"),
        r("PR02", "PK02", archive_status="ARCHIVED"),
        r("PR03", "PK03", archive_status="ACTIVE"),
        r("PR04", "PK04", archive_status="archived"),
        r("PR08", "PK08", retention_end_date="2027-02-30"),
        r("PR09", "PK09"),
        r("PR10", "PK10"),
        r("PR11", "PK11"),
        r("PR12", "PK12"),
        r("PR99", "PK99"),  # RMS-only orphan: MISSING_DMS
    ]
    versions = [
        v("PV01", "PK01", 1),
        *(v(f"PV0{n}", f"PK0{n}", 1) for n in range(2, 9)),
        v("PV10", "PK10", 1),
        v("PV11", "PK10", 2),
        v("PV12", "PK11", 1),
        v("PV13", "PK11", 3),
    ]

    def event(i, doc, kind, workflow, minute):
        return a(
            i,
            document_id=doc,
            activity_type=kind,
            workflow_id=workflow,
            activity_timestamp=_at(minute),
        )

    activities = [
        event("PA01", "PK01", "SUBMITTED", "PW01", 1),  # valid pair
        event("PA02", "PK01", "APPROVED", "PW01", 2),
        event("PA03", "PK01", "VIEWED", None, 3),
        event("PA04", "PK02", "APPROVED", "PW02", 1),  # no submission
        event("PA05", "PK03", "SUBMITTED", "PW03", 1),  # rejected, resubmitted
        event("PA06", "PK03", "REJECTED", "PW03", 2),
        event("PA07", "PK03", "SUBMITTED", "PW04", 3),
        event("PA08", "PK03", "APPROVED", "PW04", 4),
        event("PA09", "PK04", "SUBMITTED", "PW05", 1),  # decided in another workflow
        event("PA10", "PK04", "APPROVED", "PW06", 2),
        event("PA11", "PK05", "APPROVED", None, 1),  # decision outside a workflow
        event("PA12", "PK06", "SUBMITTED", "PW07", 1),  # a second decision
        event("PA13", "PK06", "APPROVED", "PW07", 2),
        event("PA14", "PK06", "REJECTED", "PW07", 3),
        event("PA15", "PK07", "SUBMITTED", "PW08", 1),  # same time: ordered by ID
        event("PA16", "PK07", "APPROVED", "PW08", 1),
        event("PA17", "PK10", "APPROVED", "PW09", 1),  # approval before submission
        event("PA18", "PK10", "SUBMITTED", "PW09", 2),
        event("PA19", "PK11", "SUBMITTED", "PW10", 1),  # open submission (PENDING)
    ]
    rows = {
        "departments": [ss._dep("PD1", department_head_id="")],
        "employees": [ss._emp("PE1")],
        "documents": documents,
        "document_versions": versions,
        "records": records,
        "document_activities": activities,
    }
    return {
        name: ss.synthetic_bronze_rows(name, values) for name, values in rows.items()
    }


def probe_state() -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    """Silver-shaped compared tables and quarantine of the probe batch.

    One valid VIEWED event is moved to another batch, so the alignment
    measure has a failing row in the probe without changing any finding.
    """
    result = ss.run_reference(
        probe_inputs(),
        {},
        [],
        ss.DATASET_ORDER,
        PROBE_RUN,
        datetime.fromisoformat("2026-01-03T00:00:00+00:00"),
    )
    tables = {
        d: [dict(r) for r in result.tables[d]]
        for d in ("documents", "document_versions", "records", "document_activities")
    }
    viewed = next(
        r for r in tables["document_activities"] if r["activity_id"] == "PA03"
    )
    viewed["batch_id"] = OTHER_BATCH
    return tables, [dict(q) for q in result.quarantine]
