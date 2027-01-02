"""Gold dimensions, facts, reports and upstream gates (T10, local only).

These tests exercise ``notebooks/gold_support.py`` without Spark, Delta or
Databricks. Inputs come from the earlier reference engines:

- small synthetic batches for single rules, boundaries and gate decisions;
- the fixtures through the real chain: generator (T3) -> extractor (T5) ->
  Bronze reader (T6) -> Silver reference (T7) -> quality gate (T8) ->
  reconciliation (T9) -> Gold.

Expected values are computed here independently from the Silver rows (plain
counting, not the Gold code), and the approved fixture keys are checked. The
expected-errors manifest is read in tests only; production code never reads
it. The Spark engine (``gold_spark.py``) is compared with the reference by the
notebook's engine self-check in Databricks, not here.
"""

from __future__ import annotations

import copy
import dataclasses
import json
from collections import Counter, defaultdict
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from ingestion.pipeline import ExtractionRequest, extract_batch
from notebooks import bronze_support as bs
from notebooks import gold_support as gs
from notebooks import quality_support as qs
from notebooks import reconcile_support as rs
from notebooks import silver_support as ss
from tests.unit.ingestion_support import FakeConnector, tables_from_fixture
from tests.unit.test_quality_support import (
    ALL,
    DEMO,
    QUALITY_RUN,
    QUALITY_UTC,
    SILVER_REPLAY,
    _full,
    delivery_events,
    silver,
    silver_events,
)
from tests.unit.test_quality_support import evidence as quality_evidence
from tests.unit.test_reconcile_support import (
    RECON_RUN,
    RECON_UTC,
    full_inputs,
    recon_evidence,
    reconcile,
)
from tests.unit.test_silver_support import (
    AS_OF,
    act,
    bronze_inputs,
    doc,
    emp,
    rec,
    ver,
)

GOLD_RUN, GOLD_REPLAY = "7" * 32, "8" * 32
GOLD_UTC = datetime(2027, 1, 3, 11, 0, tzinfo=UTC)
REPORTING = date(2026, 12, 30)
MAPPINGS = {
    "demo": {"bronze": "bronze", "silver": "silver", "audit": "audit", "gold": "gold"},
    "small": {
        "bronze": "bronze",
        "silver": "silver_small",
        "audit": "audit",
        "gold": "gold_small",
    },
}


# --- Building evidence like a Databricks run ------------------------------------------


def gparams(
    profile: str = "small",
    batch_id: str = "b1",
    run_id: str = GOLD_RUN,
    reporting: date = REPORTING,
    mapping: dict[str, str] | None = None,
) -> gs.GoldParameters:
    raw = {
        "catalog": "workspace",
        "schema_mapping": json.dumps(mapping or MAPPINGS[profile]),
        "profile": profile,
        "batch_id": batch_id,
        "reporting_date": reporting.isoformat(),
        "table_prefix": "",
        "run_id": run_id,
    }
    parsed, errors = gs.parse_parameters(raw, lambda: run_id)
    assert not errors, errors
    return parsed


def _dated(p: ss.SilverParameters, run_id: str, reporting: date):
    return dataclasses.replace(p, run_id=run_id, reporting_date=reporting)


def quality(
    result: ss.SilverResult,
    gp: gs.GoldParameters,
    variant: str,
    events: list[dict[str, Any]],
    run_id: str = QUALITY_RUN,
    utc: datetime = QUALITY_UTC,
) -> list[dict[str, Any]]:
    """data_quality_results rows of one T8 attempt, with the Gold fields."""
    qp = _dated(gp.silver, run_id, gp.reporting_date)
    report = qs.evaluate(qp, quality_evidence(result, qp, variant, events), utc)
    return [{k: r[k] for k in gs.QUALITY_FIELDS} for r in report.rows]


def reconciliation(
    result: ss.SilverResult,
    gp: gs.GoldParameters,
    variant: str,
    quality_rows: list[dict[str, Any]],
    events: list[dict[str, Any]],
    run_id: str = RECON_RUN,
    utc: datetime = RECON_UTC,
    final: str | None = rs.COMPLETED,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], rs.ReconcileReport]:
    """(run log rows, stored findings, report) of one T9 attempt."""
    rp = _dated(gp.silver, run_id, gp.reporting_date)
    report = reconcile(
        result, rp, recon_evidence(result, rp, variant, quality_rows, events)
    )
    rows = [report.event(rs.STARTED, RECON_UTC), *report.rule_rows]
    findings = list(report.findings)
    if final:
        rows.append(report.event(final, RECON_UTC + timedelta(seconds=1)))
    shift = utc - RECON_UTC
    rows = [
        {k: r[k] for k in gs.RECONCILE_FIELDS} | {"event_utc": r["event_utc"] + shift}
        for r in rows
    ]
    if final != rs.COMPLETED:
        findings = []
    return rows, findings, report


@dataclasses.dataclass
class Case:
    gp: gs.GoldParameters
    result: ss.SilverResult
    evidence: gs.GoldEvidence
    findings: list[dict[str, Any]]  # every stored finding, of every attempt


def case(
    result: ss.SilverResult,
    profile: str = "small",
    batch_id: str = "b1",
    variant: str = "clean",
    run_id: str = GOLD_RUN,
    reporting: date = REPORTING,
) -> Case:
    gp = gparams(profile, batch_id, run_id, reporting)
    events = silver_events(result, gp.silver, variant)
    rows = quality(result, gp, variant, events)
    runs, findings, _ = reconciliation(result, gp, variant, rows, events)
    return Case(gp, result, evidence(result, gp, variant, events, rows, runs), findings)


def evidence(result, gp, variant, events, quality_rows, runs) -> gs.GoldEvidence:
    return gs.GoldEvidence(
        deliveries=delivery_events(result, gp.batch_id, gp.profile, variant),
        silver_events=events,
        quality_rows=quality_rows,
        reconcile_rows=runs,
        schema_problems={n: [] for n in (*result.tables, rs.RESULTS_TABLE)},
    )


def run(
    c: Case, tables: dict | None = None
) -> tuple[gs.GoldReport, gs.GoldModel | None]:
    """What 05_gold does: upstream checks, then build only if they pass."""
    c.evidence.stored_findings = lambda run_id: sum(
        f["run_id"] == run_id for f in c.findings
    )
    upstream = gs.check_upstream(c.gp, c.evidence)
    model = None
    if upstream.ok:
        ctx = gs.context(c.gp, upstream, c.evidence.quality_rows)
        source = tables or c.result.tables
        mine = [
            {k: f[k] for k in gs.FINDING_FIELDS}
            for f in c.findings
            if f["run_id"] == upstream.reconciliation.run_id
        ]
        inputs = {d: source[d] for d in gs.silver_inputs(c.gp.datasets)}
        model = gs.build(inputs, mine, ctx)
    return gs.evaluate(c.gp, upstream, model, GOLD_UTC), model


def outcome(report: gs.GoldReport, item: str) -> dict[str, Any]:
    (row,) = [r for r in report.rule_rows if r["item"] == item]
    return row


def rows_of(model: gs.GoldModel, table: str) -> list[dict[str, Any]]:
    return model.frames[table]


def by(rows: list[dict[str, Any]], *names: str) -> dict:
    return {tuple(r[n] for n in names) if len(names) > 1 else r[names[0]]: r
            for r in rows}  # fmt: skip


def full(**datasets: list[dict[str, Any]]) -> ss.SilverResult:
    return silver(full_inputs(**datasets), ALL)


def completed(c: Case) -> gs.GoldModel:
    report, model = run(c)
    assert report.status == gs.COMPLETED, report.blocking()
    assert model is not None
    return model


# --- Catalogue ------------------------------------------------------------------------


def test_section_21_tables_and_section_6_reports() -> None:
    assert [n for n, t in gs.TABLES.items() if t.kind == "DIMENSION"] == [
        "dim_department",
        "dim_employee",
        "dim_document",
        "dim_date",
    ]
    facts = {n: t.key for n, t in gs.TABLES.items() if t.kind == "FACT"}
    assert facts == {
        "fact_document_activity": ("activity_id",),
        "fact_document_workflow": ("document_id", "workflow_id"),
        "fact_document_snapshot": ("reporting_date", "document_id"),
    }
    summaries = {n: t.key for n, t in gs.TABLES.items() if t.kind == "SUMMARY"}
    assert summaries == {
        "document_summary": ("reporting_date", "department_id", "document_status"),
        "ownership_summary": ("reporting_date", "department_id", "owner_flag"),
        "expiry_summary": ("reporting_date", "expiry_bucket"),
        "reconciliation_summary": ("reporting_date", "rule_code"),
        "workflow_summary": ("reporting_date", "department_id"),
        "data_quality_summary": ("reporting_date", "dataset"),
    }
    for table in gs.TABLES.values():
        assert set(table.key) <= set(table.names)
        assert table.names[-1] == gs.RUN_ID_COLUMN
        # Dated tables own their reporting date; dimensions are current state.
        assert (table.write == gs.DATED) == ("reporting_date" in table.key)


def test_demo_skips_what_needs_versions_or_activities() -> None:
    demo, small = gparams("demo"), gparams("small")
    skipped = set(gs.TABLES) - set(gs.active_tables(demo.datasets))
    assert skipped == {"fact_document_activity", "fact_document_workflow",
                       "workflow_summary"}  # fmt: skip
    assert gs.active_tables(small.datasets) == tuple(gs.TABLES)
    assert gs.silver_inputs(demo.datasets) == ("departments", "employees", "documents")
    # Records are compared by T9; Gold reads its findings, not the records.
    assert "records" not in gs.silver_inputs(small.datasets)
    assert "WORKFLOW_TOTALS" not in gs.active_rules(demo.datasets)


def test_expiry_buckets_are_calendar_days_with_inclusive_limits() -> None:
    expected = {
        None: gs.NO_DATE,
        -400: gs.EXPIRED,
        -1: gs.EXPIRED,
        0: "0-7",
        7: "0-7",
        8: "8-30",
        30: "8-30",
        31: "31-60",
        60: "31-60",
        61: "61-90",
        90: "61-90",
        91: gs.LATER,
        5000: gs.LATER,
    }
    assert {d: gs.expiry_bucket(d) for d in expected} == expected
    assert gs.EXPIRY_BUCKETS == (gs.EXPIRED, "0-7", "8-30", "31-60", "61-90",
                                 gs.LATER, gs.NO_DATE)  # fmt: skip
    # Calendar days from the fixed reporting date, across a year end.
    assert gs.days_to_expiry(date(2027, 1, 6), REPORTING) == 7
    assert gs.days_to_expiry(date(2026, 12, 29), REPORTING) == -1
    assert gs.days_to_expiry(None, REPORTING) is None


# --- Parameters -----------------------------------------------------------------------


def test_gold_schema_is_a_separate_mapped_role() -> None:
    gp = gparams("small")
    assert gp.gold_namespace == "workspace.gold_small."
    assert gp.gold_table("fact_document_snapshot") == (
        "`workspace`.`gold_small`.`fact_document_snapshot`"
    )
    assert gp.runs_table == "`workspace`.`audit`.`gold_runs`"
    assert gp.namespace == "workspace.silver_small."
    base = {
        "catalog": "workspace",
        "profile": "small",
        "batch_id": "b1",
        "reporting_date": "2026-12-30",
        "table_prefix": "",
        "run_id": "",
    }
    for mapping, message in (
        ({**MAPPINGS["small"], "gold": None}, "schema_mapping.gold"),
        ({k: v for k, v in MAPPINGS["small"].items() if k != "gold"}, "gold"),
        ({**MAPPINGS["small"], "gold": "silver_small"}, "must differ"),
        ({**MAPPINGS["small"], "gold": "audit"}, "must differ"),
    ):
        raw = {**base, "schema_mapping": json.dumps(mapping)}
        parsed, errors = gs.parse_parameters(raw, lambda: "1" * 32)
        assert parsed is None and any(message in e for e in errors), errors


# --- Fixtures through the real chain --------------------------------------------------


@pytest.fixture(scope="module")
def demo_state(demo_dir: Path, tmp_path_factory: pytest.TempPathFactory):
    from tests.unit.ingestion_support import SETTINGS

    batch_dir = extract_batch(
        ExtractionRequest(
            profile="demo",
            output_dir=tmp_path_factory.mktemp("gold-demo"),
            source_dir=demo_dir.parent,
            batch_id="demo-batch",
        ),
        mysql_settings=SETTINGS,
        mysql_connect=FakeConnector(tables_from_fixture(demo_dir / "clean")),
        clock=lambda: AS_OF,
    ).batch_dir
    inputs = bronze_inputs(batch_dir, DEMO)
    return inputs, silver(inputs, DEMO)


@pytest.fixture(scope="module")
def faulty_state(small_dir: Path, tmp_path_factory: pytest.TempPathFactory):
    return _full(small_dir, tmp_path_factory, "faulty")


@pytest.fixture(scope="module")
def clean_state(small_dir: Path, tmp_path_factory: pytest.TempPathFactory):
    return _full(small_dir, tmp_path_factory, "clean")


@pytest.fixture(scope="module")
def demo_gold(demo_state):
    _, result = demo_state
    c = case(result, "demo", "demo-batch", "clean")
    report, model = run(c)
    return c, report, model


@pytest.fixture(scope="module")
def faulty_gold(faulty_state):
    _, result = faulty_state
    c = case(result, "small", "full-faulty", "faulty")
    report, model = run(c)
    return c, report, model


def test_demo_acceptance_fixture(demo_gold) -> None:
    """Section 9: four documents, two active exceptions, DOC004 contributes none."""
    c, report, model = demo_gold
    assert report.status == gs.COMPLETED, report.blocking()
    assert report.detail == "10 table(s) for reporting date 2026-12-30"
    assert [len(rows_of(model, t)) for t in ("dim_department", "dim_employee",
            "dim_document", "fact_document_snapshot")] == [2, 3, 4, 4]  # fmt: skip
    snapshot = by(rows_of(model, "fact_document_snapshot"), "document_id")
    assert {
        d: (r["document_status"], r["department_id"], r["owner_flag"])
        for d, r in snapshot.items()
    } == {  # fmt: skip
        "DOC001": ("ACTIVE", "DEP001", ss.INACTIVE_OWNER),
        "DOC002": ("ACTIVE", "DEP001", ss.VALID),
        "DOC003": ("ACTIVE", "DEP002", ss.MISSING_OWNER),
        "DOC004": ("ARCHIVED", "DEP002", ss.VALID),
    }
    ownership = rows_of(model, "ownership_summary")
    exceptions = {
        (r["department_id"], r["owner_flag"]): r["active_document_count"]
        for r in ownership
        if r["owner_flag"] != ss.VALID and r["active_document_count"]
    }
    assert exceptions == {("DEP001", ss.INACTIVE_OWNER): 1,
                          ("DEP002", ss.MISSING_OWNER): 1}  # fmt: skip
    dep2_valid = by(ownership, "department_id", "owner_flag")["DEP002", ss.VALID]
    assert (dep2_valid["document_count"], dep2_valid["active_document_count"]) == (1, 0)
    assert not snapshot["DOC004"]["is_active_ownership_exception"]
    assert sum(r["is_active_ownership_exception"] for r in snapshot.values()) == 2
    documents = {(r["department_id"], r["document_status"]): r["document_count"]
                 for r in rows_of(model, "document_summary")}  # fmt: skip
    assert documents == {("DEP001", "ACTIVE"): 2, ("DEP002", "ACTIVE"): 1,
                         ("DEP002", "ARCHIVED"): 1}  # fmt: skip
    assert (
        by(rows_of(model, "dim_department"), "department_id")["DEP001"][
            "department_name"
        ]
        == "Underwriting"
    )


def test_demo_reports_no_fabricated_versions_records_or_workflows(demo_gold) -> None:
    c, report, model = demo_gold
    for table in ("fact_document_activity", "fact_document_workflow",
                  "workflow_summary"):  # fmt: skip
        assert table not in model.frames
        assert outcome(report, table)["status"] == gs.SKIPPED
    assert outcome(report, "WORKFLOW_TOTALS")["status"] == gs.SKIPPED
    for row in rows_of(model, "fact_document_snapshot"):
        for name in gs_measures():
            assert row[name] is None, name
    # T9 skipped every comparison: the rules are listed, with NULL counts.
    summary = rows_of(model, "reconciliation_summary")
    assert sorted(r["rule_code"] for r in summary) == sorted(rs.FINDING_RULES)
    assert {r["rule_status"] for r in summary} == {gs.SKIPPED}
    assert all(r["finding_count"] is None and r["affected_documents"] is None
               for r in summary)  # fmt: skip
    quality_rows = rows_of(model, "data_quality_summary")
    assert [r["dataset"] for r in quality_rows] == list(DEMO)
    assert all(r["is_balanced"] for r in quality_rows)
    # The three ownership warnings of the demo stay inside accepted.
    assert by(quality_rows, "dataset")["documents"]["quality_warning_rules"] == 3
    gate = outcome(report, "QUALITY_GATE_EVIDENCE")
    assert gate["status"] == gs.PASS and "3 warning(s) do not block" in gate["detail"]


def test_demo_replay_keeps_every_report_identical(demo_state, demo_gold) -> None:
    inputs, first = demo_state
    c, _, model = demo_gold
    replay = silver(inputs, DEMO, first, run_id=SILVER_REPLAY)
    again = completed(case(replay, "demo", "demo-batch", "clean", GOLD_REPLAY))
    assert comparable(again) == comparable(model)
    # The section 9 replay: four current documents, two active exceptions.
    snapshot = rows_of(again, "fact_document_snapshot")
    assert len(snapshot) == 4
    assert sum(r["is_active_ownership_exception"] for r in snapshot) == 2


def gs_measures() -> tuple[str, ...]:
    return ("version_count", "activity_count", "workflow_count",
            "pending_workflow_count", "reconciliation_issue_count")  # fmt: skip


def comparable(model: gs.GoldModel, skip=("silver_run_id", gs.RUN_ID_COLUMN)):
    """Tables without run-specific lineage, as sorted JSON rows."""
    return {
        name: ss.canonical_rows(
            rows, [n for n in gs.TABLES[name].names if n not in skip]
        )  # fmt: skip
        for name, rows in model.frames.items()
    }


def _bucket(expiry: date | None) -> str:
    """Independent expiry bucket (explicit date comparisons, no Gold code)."""
    if expiry is None:
        return gs.NO_DATE
    for limit, name in ((-1, gs.EXPIRED), (7, "0-7"), (30, "8-30"), (60, "31-60"),
                        (90, "61-90")):  # fmt: skip
        if expiry <= REPORTING + timedelta(days=limit):
            return name
    return gs.LATER


def test_full_faulty_fixture_totals(faulty_state, faulty_gold) -> None:
    _, result = faulty_state
    c, report, model = faulty_gold
    assert report.status == gs.COMPLETED, report.blocking()
    for code in gs.PRECONDITIONS + gs.VALIDATIONS:
        assert outcome(report, code)["status"] in (gs.PASS, gs.WARN), code
    silver_rows = result.tables
    sizes = {t: len(rows_of(model, t)) for t in gs.ENGINE_TABLES}
    assert sizes["dim_department"] == len(silver_rows["departments"]) == 10
    assert sizes["dim_employee"] == len(silver_rows["employees"]) == 100
    assert sizes["dim_document"] == len(silver_rows["documents"]) == 1000
    assert sizes["fact_document_snapshot"] == 1000
    # The duplicated ACT row was collapsed by Silver and is not reintroduced.
    activities = silver_rows["document_activities"]
    assert sizes["fact_document_activity"] == len(activities) == 5000
    assert len({a["activity_id"] for a in activities}) == 5000
    for name in ("document_summary", "ownership_summary", "expiry_summary"):
        assert sum(r["document_count"] for r in rows_of(model, name)) == 1000

    documents = silver_rows["documents"]
    statuses = Counter((d["department_id"], d["document_status"]) for d in documents)
    assert {(r["department_id"], r["document_status"]): r["document_count"]
            for r in rows_of(model, "document_summary")} == dict(statuses)  # fmt: skip
    exceptions = Counter(
        (d["department_id"], d["owner_flag"])
        for d in documents
        if d["document_status"] == "ACTIVE" and d["owner_flag"] != ss.VALID
    )
    assert {
        (r["department_id"], r["owner_flag"]): r["active_document_count"]
        for r in rows_of(model, "ownership_summary")
        if r["owner_flag"] != ss.VALID and r["active_document_count"]
    } == dict(exceptions)
    buckets = Counter(_bucket(d["expiry_date"]) for d in documents)
    active = Counter(
        _bucket(d["expiry_date"]) for d in documents if d["document_status"] == "ACTIVE"
    )
    expiry = by(rows_of(model, "expiry_summary"), "expiry_bucket")
    assert {b: r["document_count"] for b, r in expiry.items()} == {
        b: buckets[b] for b in gs.EXPIRY_BUCKETS
    }
    assert {b: r["active_document_count"] for b, r in expiry.items()} == {
        b: active[b] for b in gs.EXPIRY_BUCKETS
    }


def test_full_faulty_reconciliation_summary(faulty_gold) -> None:
    c, report, model = faulty_gold
    summary = by(rows_of(model, "reconciliation_summary"), "rule_code")
    counts = {r: (s["rule_status"], s["finding_count"], s["affected_documents"])
              for r, s in summary.items()}  # fmt: skip
    assert counts == {
        "ARCHIVE_CONFLICT": (gs.WARN, 1, 1),
        "MISSING_RMS": (gs.WARN, 1, 1),
        # Quarantined counterpart reported apart from a missing registration.
        "QUARANTINED_RMS": (gs.WARN, 1, 1),
        # RMS-only orphan: counted although no document row exists.
        "MISSING_DMS": (gs.WARN, 1, 1),
        "QUARANTINED_DMS": (gs.PASS, 0, 0),
        "VERSION_MISMATCH": (gs.PASS, 0, 0),
        "INVALID_SEQUENCE": (gs.PASS, 0, 0),
    }
    assert summary["ARCHIVE_CONFLICT"]["evaluated"] == 998
    orphan = next(f for f in c.findings if f["rule_code"] == "MISSING_DMS")
    assert orphan["document_id"] == "DOC001001"
    snapshot = by(rows_of(model, "fact_document_snapshot"), "document_id")
    assert "DOC001001" not in snapshot  # no invented document
    issues = {d: r["reconciliation_issue_count"] for d, r in snapshot.items()
              if r["reconciliation_issue_count"]}  # fmt: skip
    assert issues == {"DOC000007": 1, "DOC000010": 1, "DOC000014": 1}
    assert {r["reconciliation_run_id"] for r in summary.values()} == {RECON_RUN}


def test_full_faulty_data_quality_summary(faulty_state, faulty_gold) -> None:
    _, result = faulty_state
    c, report, model = faulty_gold
    rows = by(rows_of(model, "data_quality_summary"), "dataset")
    assert list(rows) == list(ALL)
    for dataset, counts in result.accounting.items():
        row = rows[dataset]
        assert {n: row[n] for n in ("received", *gs.ACCOUNTED, "warning_rows")} == {
            n: getattr(counts, n) for n in ("received", *gs.ACCOUNTED, "warning_rows")
        }
        assert row["received"] == sum(row[n] for n in gs.ACCOUNTED)
        assert row["is_balanced"] and row["source_system"] == (
            bs.DATASETS[dataset].source_system
        )
    assert (rows["records"]["received"], rows["records"]["rejected"]) == (1000, 1)
    assert rows["records"]["rejection_rate"] == 0.001
    assert rows["document_activities"]["duplicate"] == 1
    assert {r["silver_run_id"] for r in rows.values()} == {ss_run(c)}


def ss_run(c: Case) -> str:
    return gs.check_upstream(c.gp, c.evidence).silver_run.run_id


def independent_workflows(activities, documents) -> dict[str, dict[str, Any]]:
    """Per department: attempts, pending and the mean approval (plain pairing).

    A separate implementation of the rules in the Gold module docstring for
    the generated sequences: one submission followed by one decision, or an
    open submission.
    """
    department = {d["document_id"]: d["department_id"] for d in documents}
    groups = defaultdict(list)
    for a in activities:
        if a["workflow_id"] and a["activity_type"] in ("SUBMITTED", "APPROVED",
                                                       "REJECTED"):  # fmt: skip
            groups[a["document_id"], a["workflow_id"]].append(a)
    out: dict[str, dict[str, Any]] = defaultdict(
        lambda: {"attempts": 0, "pending": 0, "rejected": 0, "approvals": []}
    )
    for (document_id, _), events in groups.items():
        events.sort(key=lambda e: (e["activity_timestamp"], e["activity_id"]))
        kinds = [e["activity_type"] for e in events]
        row = out[department.get(document_id)]
        row["attempts"] += 1
        if kinds == ["SUBMITTED"]:
            row["pending"] += 1
        elif kinds == ["SUBMITTED", "REJECTED"]:
            row["rejected"] += 1
        elif kinds == ["SUBMITTED", "APPROVED"]:
            delta = events[1]["activity_timestamp"] - events[0]["activity_timestamp"]
            row["approvals"].append(delta)
        else:
            raise AssertionError(f"unexpected generated sequence {kinds}")
    return out


def test_full_faulty_workflows_match_an_independent_pairing(faulty_state, faulty_gold):
    _, result = faulty_state
    c, report, model = faulty_gold
    expected = independent_workflows(
        result.tables["document_activities"], result.tables["documents"]
    )
    summary = by(rows_of(model, "workflow_summary"), "department_id")
    assert set(summary) == set(expected)
    for dep, want in expected.items():
        row = summary[dep]
        assert row["workflow_attempts"] == want["attempts"]
        assert row["pending_attempts"] == want["pending"]
        assert row["rejected_attempts"] == want["rejected"]
        assert row["approved_attempts"] == len(want["approvals"])
        assert row["invalid_attempts"] == row["ambiguous_attempts"] == 0
        mean = sum(want["approvals"], timedelta()) / len(want["approvals"])
        assert row["mean_approval_seconds"] == pytest.approx(mean.total_seconds())
    workflows = rows_of(model, "fact_document_workflow")
    assert all(w["elapsed_seconds"] is None or w["elapsed_seconds"] >= 0
               for w in workflows)  # fmt: skip
    # Pending and rejected attempts never carry an approval duration.
    assert all(w["elapsed_seconds"] is None for w in workflows
               if w["workflow_status"] == gs.PENDING)  # fmt: skip
    snapshot = rows_of(model, "fact_document_snapshot")
    assert sum(r["workflow_count"] for r in snapshot) == len(workflows)
    assert sum(r["pending_workflow_count"] for r in snapshot) == sum(
        w["pending"] for w in expected.values()
    )


def test_full_faulty_version_measures_keep_the_gap(faulty_state, faulty_gold) -> None:
    _, result = faulty_state
    _, _, model = faulty_gold
    snapshot = by(rows_of(model, "fact_document_snapshot"), "document_id")
    versions = Counter(v["document_id"] for v in result.tables["document_versions"])
    assert {d: r["version_count"] for d, r in snapshot.items()} == {
        d: versions[d] for d in snapshot
    }
    gap = snapshot["DOC000002"]  # a version gap, no VERSION_MISMATCH (T9)
    assert gap["max_version_number"] == gap["current_version"]
    assert gap["version_count"] < gap["max_version_number"]
    assert sum(r["version_count"] for r in snapshot.values()) == 2499


def test_full_faulty_replay_gives_identical_reports(faulty_state, faulty_gold) -> None:
    inputs, first = faulty_state
    _, _, model = faulty_gold
    replay = silver(inputs, ALL, first, run_id=SILVER_REPLAY)
    again = completed(case(replay, "small", "full-faulty", "faulty", GOLD_REPLAY))
    assert comparable(again) == comparable(model)


def test_full_clean_fixture_has_no_reconciliation_issue(clean_state) -> None:
    _, result = clean_state
    model = completed(case(result, "small", "full-clean", "clean"))
    summary = rows_of(model, "reconciliation_summary")
    assert {r["rule_status"] for r in summary} == {gs.PASS}
    assert sum(r["finding_count"] for r in summary) == 0
    assert all(r["reconciliation_issue_count"] == 0
               for r in rows_of(model, "fact_document_snapshot"))  # fmt: skip


def test_every_fact_date_is_in_dim_date(faulty_gold) -> None:
    _, _, model = faulty_gold
    calendar_days = {r["calendar_date"] for r in rows_of(model, "dim_date")}
    first, last = model.bounds
    assert (first.month, first.day, last.month, last.day) == (1, 1, 12, 31)
    assert len(calendar_days) == (last - first).days + 1
    used = {REPORTING}
    used |= {a["activity_date"] for a in rows_of(model, "fact_document_activity")}
    used |= {s["expiry_date"] for s in rows_of(model, "fact_document_snapshot")}
    used |= {w["submitted_date"] for w in rows_of(model, "fact_document_workflow")}
    assert used - {None} <= calendar_days


# --- Dimensions and calendar ----------------------------------------------------------


def test_dim_date_attributes() -> None:
    rows = by(gs.dim_date_rows((date(2026, 1, 1), date(2027, 12, 31)), GOLD_RUN),
              "calendar_date")  # fmt: skip
    assert len(rows) == 365 * 2
    day = rows[REPORTING]
    assert {
        k: day[k]
        for k in (
            "year",
            "quarter",
            "month",
            "month_name",
            "day_of_month",
            "day_of_week",
            "day_name",
            "iso_week",
            "is_weekend",
            "year_month",
        )
    } == {  # fmt: skip
        "year": 2026,
        "quarter": 4,
        "month": 12,
        "month_name": "December",
        "day_of_month": 30,
        "day_of_week": 3,
        "day_name": "Wednesday",
        "iso_week": 53,
        "is_weekend": False,
        "year_month": "2026-12",
    }
    assert rows[date(2027, 1, 3)]["is_weekend"]  # a Sunday
    assert rows[date(2027, 1, 3)]["day_of_week"] == 7


def test_date_bounds_cover_whole_years_and_the_reporting_date() -> None:
    assert gs.date_bounds([date(2024, 5, 1), None], REPORTING) == (
        date(2024, 1, 1),
        date(2026, 12, 31),
    )
    assert gs.date_bounds([], REPORTING) == (date(2026, 1, 1), date(2026, 12, 31))


def test_dimensions_keep_latest_fields_and_missing_references() -> None:
    result = full(
        employees=[emp(), emp("E2", department_id="D9")],
        documents=[doc(), doc("DOC2", owner_id="E404", department_id="D9")],
    )
    model = completed(case(result))
    employees = by(rows_of(model, "dim_employee"), "employee_id")
    assert employees["E1"]["is_active"] and employees["E2"]["department_id"] == "D9"
    documents = by(rows_of(model, "dim_document"), "document_id")
    assert documents["DOC2"]["owner_flag"] == ss.INVALID_OWNER
    # Unknown references are kept and counted, never joined away.
    assert model.metrics["refs.document_owner"] == 1
    assert model.metrics["refs.document_department"] == 1
    assert model.metrics["refs.employee_department"] == 1
    assert len(rows_of(model, "fact_document_snapshot")) == 2
    names = by(rows_of(model, "document_summary"), "department_id", "document_status")
    assert names["D9", "ACTIVE"]["department_name"] is None


# --- Ownership ------------------------------------------------------------------------


def test_ownership_flags_and_archived_documents() -> None:
    result = full(
        employees=[
            emp(),
            emp("E2", employment_status="RESIGNED", exit_date="2026-12-20"),
        ],  # fmt: skip
        documents=[
            doc("DOC1"),
            doc("DOC2", owner_id="E2"),
            doc("DOC3", owner_id=None),
            doc("DOC4", owner_id="E404"),
            doc("DOC5", owner_id="E2", document_status="ARCHIVED"),
            doc("DOC6", owner_id=None, document_status="DRAFT"),
        ],
    )
    model = completed(case(result))
    summary = by(rows_of(model, "ownership_summary"), "department_id", "owner_flag")
    counts = {flag: (r["document_count"], r["active_document_count"])
              for (_, flag), r in summary.items()}  # fmt: skip
    assert counts == {
        ss.VALID: (1, 1),
        ss.INACTIVE_OWNER: (2, 1),  # the archived document is not active
        ss.MISSING_OWNER: (2, 1),  # the draft is not active
        ss.INVALID_OWNER: (1, 1),
    }
    exceptions = [r["document_id"] for r in rows_of(model, "fact_document_snapshot")
                  if r["is_active_ownership_exception"]]  # fmt: skip
    assert sorted(exceptions) == ["DOC2", "DOC3", "DOC4"]


# --- Workflows ------------------------------------------------------------------------


def _ts(minutes: float) -> datetime:
    return datetime(2026, 12, 1, tzinfo=UTC) + timedelta(minutes=minutes)


def _events(*spec: tuple[str, str, float]) -> list[dict[str, Any]]:
    return [
        {
            "activity_id": i,
            "activity_type": kind,
            "activity_timestamp": _ts(minute),
            "performed_by": "E1",
        }  # fmt: skip
        for i, kind, minute in spec
    ]


@pytest.mark.parametrize(
    ("spec", "status", "issue", "elapsed"),
    [
        ([("A1", "SUBMITTED", 0), ("A2", "APPROVED", 90)], gs.APPROVED, None, 5400),
        ([("A1", "SUBMITTED", 0), ("A2", "REJECTED", 30)], gs.REJECTED, None, 1800),
        ([("A1", "SUBMITTED", 0)], gs.PENDING, None, None),
        ([("A1", "SUBMITTED", 0), ("A2", "SUBMITTED", 5)], gs.PENDING, None, None),
        ([("A1", "APPROVED", 0)], gs.INVALID, gs.DECISION_WITHOUT_SUBMISSION, None),
        (
            [("A1", "APPROVED", 0), ("A2", "SUBMITTED", 5)],
            gs.INVALID,
            gs.DECISION_WITHOUT_SUBMISSION,
            None,
        ),  # fmt: skip
        (
            [("A1", "SUBMITTED", 0), ("A2", "APPROVED", 5), ("A3", "REJECTED", 9)],
            gs.INVALID,
            gs.MULTIPLE_DECISIONS,
            None,
        ),  # fmt: skip
        (
            [("A1", "SUBMITTED", 0), ("A2", "SUBMITTED", 5), ("A3", "APPROVED", 9)],
            gs.AMBIGUOUS,
            gs.REPEATED_SUBMISSION,
            None,
        ),  # fmt: skip
        ([("A1", "SUBMITTED", 0), ("A2", "APPROVED", 0)], gs.APPROVED, None, 0),
        # Equal times are ordered by activity_id: the decision comes first.
        (
            [("A2", "SUBMITTED", 0), ("A1", "APPROVED", 0)],
            gs.INVALID,
            gs.DECISION_WITHOUT_SUBMISSION,
            None,
        ),  # fmt: skip
    ],
)
def test_workflow_attempt_classification(spec, status, issue, elapsed) -> None:
    w = gs.classify_workflow(list(reversed(_events(*spec))))  # input order ignored
    assert (w["workflow_status"], w["sequence_issue"]) == (status, issue)
    micros = None if elapsed is None else elapsed * gs.MICROS
    assert w["elapsed_micros"] == micros


def test_durations_keep_microseconds_exactly() -> None:
    start = datetime(2026, 12, 1, tzinfo=UTC)
    end = start + timedelta(days=2, seconds=5, microseconds=7)
    assert gs.micros_between(start, end) == (2 * 86_400 + 5) * gs.MICROS + 7
    assert gs.mean_seconds(3 * gs.MICROS + 1, 2) == 1.5000005
    assert gs.mean_seconds(0, 0) is None


def workflow_case(*activities: dict[str, Any]) -> gs.GoldModel:
    return completed(case(full(document_activities=list(activities))))


def _act(i: str, kind: str, workflow: str | None, hours: float, document="DOC1"):
    moment = datetime(2026, 12, 1, tzinfo=UTC) + timedelta(hours=hours)
    return act(
        i,
        document_id=document,
        activity_type=kind,
        workflow_id=workflow,
        activity_timestamp=moment.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
    )


def test_resubmission_is_a_separate_attempt_and_only_approvals_are_averaged() -> None:
    model = workflow_case(
        _act("A1", "SUBMITTED", "W1", 0),
        _act("A2", "REJECTED", "W1", 10),  # rejected: not in the approval mean
        _act("A3", "SUBMITTED", "W2", 20),  # resubmission under a new workflow
        _act("A4", "APPROVED", "W2", 22),  # approved after 2 hours
        _act("A5", "SUBMITTED", "W3", 30, "DOC2"),  # pending
        _act("A6", "APPROVED", "W4", 31, "DOC2"),  # no submission: invalid
    )
    workflows = by(rows_of(model, "fact_document_workflow"), "workflow_id")
    assert {w: r["workflow_status"] for w, r in workflows.items()} == {
        "W1": gs.REJECTED,
        "W2": gs.APPROVED,
        "W3": gs.PENDING,
        "W4": gs.INVALID,
    }
    assert workflows["W2"]["elapsed_seconds"] == 7200.0
    assert workflows["W1"]["elapsed_seconds"] == 36000.0
    assert workflows["W3"]["elapsed_seconds"] is None
    assert workflows["W4"]["elapsed_seconds"] is None
    assert workflows["W2"]["submitted_utc"] == _ts(20 * 60)
    summary = by(rows_of(model, "workflow_summary"), "department_id")
    assert summary["D1"]["workflow_attempts"] == 2
    assert summary["D1"]["mean_approval_seconds"] == 7200.0  # W2 only
    # DOC2 is not a Silver document: its workflows keep a NULL department.
    unassigned = summary[None]
    assert (unassigned["pending_attempts"], unassigned["invalid_attempts"]) == (1, 1)
    assert unassigned["mean_approval_seconds"] is None
    unknown = [r for r in rows_of(model, "fact_document_workflow")
               if not r["document_known"]]  # fmt: skip
    assert {r["workflow_id"] for r in unknown} == {"W3", "W4"}


def test_workflow_summary_keeps_unknown_document_workflows() -> None:
    model = workflow_case(
        _act("A1", "SUBMITTED", "W1", 0, "DOC404"),
        _act("A2", "APPROVED", "W1", 1, "DOC404"),
    )
    (summary,) = rows_of(model, "workflow_summary")
    assert summary["department_id"] is None and summary["approved_attempts"] == 1
    assert model.metrics["refs.workflow_document"] == 1
    assert model.metrics["refs.activity_document"] == 2


def test_no_approval_gives_a_null_mean_not_zero() -> None:
    model = workflow_case(_act("A1", "SUBMITTED", "W1", 0))
    (summary,) = rows_of(model, "workflow_summary")
    assert summary["pending_attempts"] == 1
    assert summary["mean_approval_seconds"] is None


def test_empty_activity_feed_builds_empty_workflow_tables() -> None:
    # An empty full snapshot is blocked upstream (T8 EMPTY_SNAPSHOT); the
    # engine itself still handles an empty child dataset without inventing rows.
    c = case(full())
    tables = {**c.result.tables, "document_activities": []}
    report, model = run(c, tables)
    assert report.status == gs.COMPLETED
    assert rows_of(model, "fact_document_activity") == []
    assert rows_of(model, "fact_document_workflow") == []
    assert rows_of(model, "workflow_summary") == []
    snapshot = rows_of(model, "fact_document_snapshot")
    assert [(r["activity_count"], r["workflow_count"]) for r in snapshot] == [(0, 0)]


# --- Grain and join inflation ---------------------------------------------------------


def test_child_rows_never_multiply_documents() -> None:
    result = full(
        document_versions=[
            ver("V1"),
            ver("V2", version_number=2),
            ver("V3", version_number=3),
        ],  # fmt: skip
        documents=[doc(current_version=3)],
        document_activities=[
            _act("A1", "SUBMITTED", "W1", 0),
            _act("A2", "APPROVED", "W1", 1),
            _act("A3", "SUBMITTED", "W2", 2),
            _act("A4", "VIEWED", None, 3),
        ],
    )
    c = case(result)
    c.findings = [
        {"run_id": RECON_RUN, "document_id": "DOC1", "rule_code": "ARCHIVE_CONFLICT"},
        {"run_id": RECON_RUN, "document_id": "DOC1", "rule_code": "VERSION_MISMATCH"},
    ]
    for row in c.evidence.reconcile_rows:
        if row["rule_code"] in ("ARCHIVE_CONFLICT", "VERSION_MISMATCH"):
            row.update(status=gs.WARN, issues=1)
    model = completed(c)
    (shot,) = rows_of(model, "fact_document_snapshot")
    assert (shot["version_count"], shot["max_version_number"]) == (3, 3)
    assert (shot["activity_count"], shot["workflow_count"]) == (4, 2)
    assert (shot["pending_workflow_count"], shot["reconciliation_issue_count"]) == (
        1,
        2,
    )
    for name in ("document_summary", "ownership_summary"):
        assert [r["document_count"] for r in rows_of(model, name)] == [1]
    assert sum(r["document_count"] for r in rows_of(model, "expiry_summary")) == 1
    summary = by(rows_of(model, "reconciliation_summary"), "rule_code")
    assert summary["VERSION_MISMATCH"]["affected_documents"] == 1


def test_duplicate_silver_key_blocks_before_any_write() -> None:
    c = case(full())
    tables = copy.deepcopy(c.result.tables)
    tables["documents"].append(dict(tables["documents"][0]))
    report, model = run(c, tables)
    assert report.status == gs.BLOCKED
    assert outcome(report, "KEYS_UNIQUE")["status"] == gs.FAIL
    assert (
        "dim_document: 2 rows share a key" in outcome(report, "KEYS_UNIQUE")["detail"]
    )
    assert outcome(report, "dim_document")["status"] == gs.NOT_EVALUATED


def test_replay_with_a_new_run_changes_only_run_lineage() -> None:
    result = full()
    first = completed(case(result))
    again = completed(case(result, run_id=GOLD_REPLAY))
    assert comparable(first) == comparable(again)
    assert {r[gs.RUN_ID_COLUMN] for r in rows_of(again, "dim_document")} == {
        GOLD_REPLAY
    }


def test_reporting_dates_are_separate_snapshots() -> None:
    result = full(documents=[doc(expiry_date="2027-01-06")])
    dec30 = completed(case(result))
    dec31 = completed(case(result, reporting=date(2026, 12, 31)))
    (a,), (b,) = (rows_of(m, "fact_document_snapshot") for m in (dec30, dec31))
    assert (a["reporting_date"], a["days_to_expiry"], a["expiry_bucket"]) == (
        REPORTING, 7, "0-7")  # fmt: skip
    assert (b["reporting_date"], b["days_to_expiry"]) == (date(2026, 12, 31), 6)
    keys = {(r["reporting_date"], r["document_id"]) for r in (a, b)}
    assert len(keys) == 2  # both dates can be stored side by side


# --- Upstream evidence ----------------------------------------------------------------


def blocked(report: gs.GoldReport, *failing: str) -> None:
    assert report.status == gs.BLOCKED
    assert [r["item"] for r in report.blocking() if r["status"] == gs.FAIL] == list(
        failing
    )
    for table in gs.active_tables(ALL):
        assert outcome(report, table)["status"] == gs.NOT_EVALUATED


def test_valid_case_completes_with_every_table() -> None:
    report, model = run(case(full()))
    assert report.status == gs.COMPLETED
    assert set(model.frames) == set(gs.TABLES)
    assert outcome(report, "RECONCILIATION_EVIDENCE")["detail"].startswith(
        f"reconciliation run {RECON_RUN} COMPLETED"
    )


def test_missing_silver_run_blocks_everything() -> None:
    c = case(full())
    c.evidence.silver_events = []
    report, model = run(c)
    assert model is None
    blocked(report, "SILVER_RUN_EVIDENCE")
    assert outcome(report, "QUALITY_GATE_EVIDENCE")["status"] == gs.NOT_EVALUATED
    assert outcome(report, "RECONCILIATION_EVIDENCE")["status"] == gs.NOT_EVALUATED


def test_failed_quality_gate_blocks() -> None:
    result = full()
    c = case(result)
    broken = copy.deepcopy(result)
    broken.tables["documents"].append(dict(broken.tables["documents"][0]))
    events = c.evidence.silver_events
    newer = quality(broken, c.gp, "clean", events, "b" * 32,
                    QUALITY_UTC + timedelta(hours=1))  # fmt: skip
    c.evidence.quality_rows = c.evidence.quality_rows + newer
    report, _ = run(c)
    # The older passing attempt is not used instead of the newer failing one.
    blocked(report, "QUALITY_GATE_EVIDENCE")
    assert outcome(report, "RECONCILIATION_EVIDENCE")["status"] == gs.NOT_EVALUATED


def _later_attempt(c: Case, final: str | None, **changes: Any) -> None:
    """A newer reconciliation attempt in the run log (after the completed one)."""
    events, quality_rows = c.evidence.silver_events, c.evidence.quality_rows
    runs, findings, _ = reconciliation(
        c.result, c.gp, "clean", quality_rows, events, "e" * 32,
        RECON_UTC + timedelta(hours=1), final,
    )  # fmt: skip
    for row in runs:
        row.update(changes)
    c.evidence.reconcile_rows = c.evidence.reconcile_rows + runs
    c.findings = c.findings + findings


@pytest.mark.parametrize("final", [rs.BLOCKED, rs.FAILED, None])
def test_newer_unsuccessful_reconciliation_is_never_hidden(final) -> None:
    c = case(full())
    _later_attempt(c, final)
    report, model = run(c)
    blocked(report, "RECONCILIATION_EVIDENCE")
    detail = outcome(report, "RECONCILIATION_EVIDENCE")["detail"]
    assert detail.startswith(f"latest reconciliation attempt {'e' * 32}")
    assert ("still running" in detail) if final is None else (final in detail)


def test_historical_reconciliation_attempts_are_not_summed() -> None:
    result = full(records=[rec("R2", "DOC2")])  # one MISSING_RMS finding per attempt
    c = case(result)
    _later_attempt(c, rs.COMPLETED)
    assert len(c.findings) == 4  # history holds two attempts' findings
    model = completed(c)
    summary = by(rows_of(model, "reconciliation_summary"), "rule_code")
    assert summary["MISSING_RMS"]["finding_count"] == 1
    assert summary["MISSING_DMS"]["finding_count"] == 1  # DOC2: an orphan record
    assert summary["MISSING_RMS"]["reconciliation_run_id"] == "e" * 32
    (shot,) = rows_of(model, "fact_document_snapshot")
    assert shot["reconciliation_issue_count"] == 1


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("silver_run_id", "9" * 32, "stale evidence"),
        ("quality_run_id", "9" * 32, "stale evidence"),
        ("batch_id", "other", "batch_id other"),
        ("profile", "scale", "profile scale"),
        ("reporting_date", date(2026, 12, 31), "reporting_date 2026-12-31"),
    ],
)
def test_reconciliation_of_another_state_blocks(field, value, message) -> None:
    c = case(full())
    _later_attempt(c, rs.COMPLETED, **{field: value})
    report, _ = run(c)
    blocked(report, "RECONCILIATION_EVIDENCE")
    assert message in outcome(report, "RECONCILIATION_EVIDENCE")["detail"]


def test_missing_reconciliation_evidence_blocks() -> None:
    c = case(full())
    c.evidence.reconcile_rows = None
    report, _ = run(c)
    blocked(report, "RECONCILIATION_EVIDENCE")
    assert "run 04_reconcile" in outcome(report, "RECONCILIATION_EVIDENCE")["detail"]
    c.evidence.reconcile_rows = []
    blocked(run(c)[0], "RECONCILIATION_EVIDENCE")
    c = case(full())
    c.evidence.schema_problems[rs.RESULTS_TABLE] = [ss.MISSING_TABLE]
    blocked(run(c)[0], "RECONCILIATION_EVIDENCE")


def test_incomplete_stored_findings_block() -> None:
    c = case(full(records=[rec("R2", "DOC2")]))
    c.findings = []  # the run log counts two findings, none is stored
    report, _ = run(c)
    blocked(report, "RECONCILIATION_EVIDENCE")
    assert (
        "0 stored findings, but its run log counts 2"
        in (outcome(report, "RECONCILIATION_EVIDENCE")["detail"])
    )


def test_quality_and_reconciliation_warnings_do_not_block() -> None:
    result = full(documents=[doc(owner_id=None)], records=[rec("R2", "DOC2")])
    report, model = run(case(result))
    assert report.status == gs.COMPLETED
    assert (
        "warning(s) do not block" in outcome(report, "QUALITY_GATE_EVIDENCE")["detail"]
    )
    assert "2 finding(s)" in outcome(report, "RECONCILIATION_EVIDENCE")["detail"]


def test_rows_of_another_batch_block_the_silver_state() -> None:
    c = case(full())
    tables = copy.deepcopy(c.result.tables)
    tables["employees"][0]["batch_id"] = "older-batch"
    report, _ = run(c, tables)
    blocked(report, "SILVER_STATE")
    assert "employees: 1 current rows" in outcome(report, "SILVER_STATE")["detail"]


def test_missing_silver_table_blocks_before_reading() -> None:
    c = case(full())
    c.evidence.schema_problems["document_activities"] = [ss.MISSING_TABLE]
    report, model = run(c)
    assert model is None
    blocked(report, "SILVER_STATE")


def test_unbalanced_accounting_blocks() -> None:
    c = case(full())
    events = copy.deepcopy(c.evidence.silver_events)
    for event in events:
        if event["dataset"] == "documents":
            event["accepted"] += 1
    c.evidence.silver_events = events
    report, model = run(c)
    # T8 refuses such a run; Gold checks the balance again before writing.
    assert report.status == gs.BLOCKED and model is not None
    assert outcome(report, "ROW_ACCOUNTING")["status"] == gs.FAIL
    assert outcome(report, "ROW_ACCOUNTING")["detail"] == "documents does not balance"
    rows = by(model.frames["data_quality_summary"], "dataset")
    assert not rows["documents"]["is_balanced"] and rows["employees"]["is_balanced"]


def test_reconciliation_totals_must_match_the_run_log() -> None:
    c = case(full(records=[rec("R2", "DOC2")]))
    c.findings = c.findings + [dict(c.findings[0], rule_code="ARCHIVE_CONFLICT")]
    for row in c.evidence.reconcile_rows:
        if row["rule_code"] == "MISSING_RMS":
            row["issues"] = 2  # stored count matches, the rule counts do not
    report, _ = run(c)
    assert outcome(report, "RECONCILIATION_TOTALS")["status"] == gs.FAIL
    assert report.status == gs.BLOCKED


def test_demo_and_small_gold_namespaces_are_separate(demo_gold, faulty_gold) -> None:
    demo, small = demo_gold[0].gp, faulty_gold[0].gp
    assert demo.gold_namespace == "workspace.gold." != small.gold_namespace
    assert {demo.namespace, small.namespace} == {"workspace.silver.",
                                                "workspace.silver_small."}  # fmt: skip
    for c, report in ((demo_gold[0], demo_gold[1]), (faulty_gold[0], faulty_gold[1])):
        assert {r["gold_namespace"] for r in report.rule_rows} == {c.gp.gold_namespace}


# --- Run log --------------------------------------------------------------------------


def test_run_rows_match_the_run_table(faulty_gold) -> None:
    _, report, model = faulty_gold
    rows = [report.event(gs.STARTED, GOLD_UTC), *report.rule_rows]
    rows += [report.output(t, model.metrics[f"rows.{t}"], {}, GOLD_UTC)
             for t in model.frames]  # fmt: skip
    rows.append(report.event(gs.COMPLETED, GOLD_UTC, report.detail))
    names = [n for n, _ in gs.RUN_COLUMNS]
    assert all(list(r) == names for r in rows)
    keys = [tuple(r[k] for k in gs.RUN_KEY) for r in rows]
    assert len(set(keys)) == len(keys)
    written = by([r for r in rows if r["status"] == gs.WRITTEN], "item")
    assert written["fact_document_snapshot"]["rows"] == 1000
    assert written["fact_document_snapshot"]["category"] == "FACT"
    assert written["fact_document_snapshot"]["detail"].startswith("fact: one document")


def test_every_built_row_has_exactly_its_table_columns(faulty_gold) -> None:
    _, _, model = faulty_gold
    for name, rows in model.frames.items():
        for row in rows[:50]:
            assert list(row) == gs.TABLES[name].names, name


# --- Preflight ------------------------------------------------------------------------


class FakeStore:
    def __init__(self, tables=None, run_ids=(), bindings=(), deliveries=()):
        self.tables = tables or {}
        self.run_ids, self.bindings = set(run_ids), set(bindings)
        self.deliveries = list(deliveries)

    def table_problems(self, name, expected):
        return self.tables.get(name, [ss.MISSING_TABLE])

    def saved_deliveries(self, batch_id):
        return self.deliveries

    def gold_run_ids(self):
        return self.run_ids

    def gold_bindings(self):
        return self.bindings


def preflight(store: FakeStore, profile: str = "small", **raw: str):
    values = {
        "catalog": "workspace",
        "schema_mapping": json.dumps(MAPPINGS[profile]),
        "profile": profile,
        "batch_id": "b1",
        "reporting_date": "2026-12-30",
        "table_prefix": "",
        "run_id": GOLD_RUN,
        **raw,
    }
    return gs.run_preflight(values, True, lambda: GOLD_RUN, lambda p: [],
                            lambda p: store)  # fmt: skip


def _existing(gp: gs.GoldParameters) -> dict[str, list[str]]:
    return {gp.runs_table: []}


def test_preflight_creates_only_the_tables_of_the_mode() -> None:
    _, report = preflight(FakeStore(), "demo")
    assert report.ok
    assert set(report.new_tables) == set(gs.active_tables(DEMO)) | {gs.RUNS_TABLE}


def test_preflight_refuses_a_reused_run_id_or_a_drifted_table() -> None:
    gp = gparams()
    _, report = preflight(FakeStore(_existing(gp), run_ids={GOLD_RUN}))
    assert [c.name for c in report.failures()] == ["gold.run_id"]
    drifted = {gp.gold_table("dim_date"): ["missing columns: iso_week"]}
    _, report = preflight(FakeStore(drifted))
    assert [(c.name, c.dataset) for c in report.failures()] == [
        ("gold.table", "dim_date")
    ]


def test_preflight_keeps_scenarios_in_separate_gold_namespaces() -> None:
    gp = gparams()
    other = {("workspace.silver.", "demo")}
    _, report = preflight(FakeStore(_existing(gp), bindings=other))
    (failure,) = report.failures()
    assert failure.name == "gold.namespace_binding"
    assert "workspace.silver. (demo)" in failure.detail
    same = {("workspace.silver_small.", "small")}
    assert preflight(FakeStore(_existing(gp), bindings=same))[1].ok


def test_preflight_refuses_a_batch_of_another_profile() -> None:
    deliveries = [{"profile": "demo", "mode": bs.DEMO_MODE}]
    _, report = preflight(FakeStore(deliveries=deliveries))
    assert [c.name for c in report.failures()] == ["bronze.batch_identity"]


# --- Probe ----------------------------------------------------------------------------


def test_probe_state_exercises_every_case() -> None:
    tables, findings, ctx = gs.probe_state()
    model = gs.build(tables, findings, ctx)
    workflows = rows_of(model, "fact_document_workflow")
    assert {w["workflow_status"] for w in workflows} == set(gs.WORKFLOW_STATUSES)
    assert {w["sequence_issue"] for w in workflows} == {
        None, gs.MULTIPLE_DECISIONS, gs.DECISION_WITHOUT_SUBMISSION,
        gs.REPEATED_SUBMISSION,
    }  # fmt: skip
    assert {w["elapsed_seconds"] for w in workflows} >= {0.0, 1800.0, 3600.0, 7200.5}
    expiry = by(rows_of(model, "expiry_summary"), "expiry_bucket")
    assert all(expiry[b]["document_count"] for b in gs.EXPIRY_BUCKETS)
    assert {s["owner_flag"] for s in rows_of(model, "fact_document_snapshot")} == set(
        qs.OWNER_FLAGS
    )
    refs = {k: v for k, v in model.metrics.items() if k.startswith("refs.")}
    assert all(refs.values()), refs
    assert model.metrics["foreign.document_activities"] == 1
    # The exact duplicate event was collapsed by the T7 reference engine.
    assert len(rows_of(model, "fact_document_activity")) == 27
    assert None in {r["department_id"] for r in rows_of(model, "workflow_summary")}
    summary = by(rows_of(model, "reconciliation_summary"), "rule_code")
    assert summary["MISSING_DMS"]["affected_documents"] == 1
    assert summary["INVALID_SEQUENCE"]["finding_count"] == 2
    # Every workflow Gold calls INVALID is a decision T9 reports.
    invalid = {
        w["document_id"] for w in workflows if w["workflow_status"] == gs.INVALID
    }
    assert invalid == {"GK04", "GK05", "GK09"}


def test_compare_models_reports_differences() -> None:
    tables, findings, ctx = gs.probe_state()
    model = gs.build(tables, findings, ctx)
    same = {n: [dict(r) for r in rows] for n, rows in model.frames.items()}
    assert gs.compare_models(model, same) == []
    same["expiry_summary"][0]["document_count"] += 1
    del same["dim_date"]
    assert set(gs.compare_models(model, same)) == {
        "dim_date: not built by Spark",
        "expiry_summary: rows differ",
    }


def test_synthetic_full_batch_is_valid_silver() -> None:
    # Guard for the synthetic cases above: the full batch passes T7 unchanged.
    result = full()
    assert all(c.rejected == 0 for c in result.accounting.values())
