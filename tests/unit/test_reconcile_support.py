"""Cross-system reconciliation rules, upstream gates and run records (T9, local only).

These tests exercise ``notebooks/reconcile_support.py`` without Spark, Delta or
Databricks. Silver states come from the T7 reference engine and quality
attempts from the T8 evaluation:

- small synthetic batches for single rules and gate decisions;
- the fixtures through the real chain: generator (T3) -> extractor (T5) ->
  Bronze reader (T6) -> Silver reference (T7) -> quality gate (T8) ->
  reconciliation.

The expected-errors manifest is read here, in tests only, to check that the
findings match the injected faults; production code never reads it. The
Spark engine (``reconcile_spark.py``) is compared with the reference by the
notebook's engine self-check in Databricks, not here.
"""

from __future__ import annotations

import copy
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from ingestion.pipeline import ExtractionRequest, extract_batch
from notebooks import bronze_support as bs
from notebooks import quality_support as qs
from notebooks import reconcile_support as rs
from notebooks import silver_support as ss
from tests.unit.ingestion_support import FakeConnector, tables_from_fixture
from tests.unit.test_quality_support import (
    ALL,
    DEMO,
    EVENT_UTC,
    QUALITY_REPLAY,
    QUALITY_RUN,
    QUALITY_UTC,
    SILVER_REPLAY,
    SILVER_RUN,
    _full,
    delivery_events,
    params,
    silver,
    silver_events,
)
from tests.unit.test_quality_support import evidence as quality_evidence
from tests.unit.test_silver_support import (
    AS_OF,
    T2,
    act,
    batch,
    bronze_inputs,
    dep,
    doc,
    emp,
    rec,
    ver,
)

RECON_RUN, RECON_REPLAY = "c" * 32, "d" * 32
RECON_UTC = datetime(2027, 1, 3, 10, 0, tzinfo=UTC)
COMPARED = ("documents", "document_versions", "records", "document_activities")


# --- Building evidence like a Databricks run ------------------------------------------


def quality_rows(
    result: ss.SilverResult,
    p: ss.SilverParameters,
    variant: str,
    run_id: str = QUALITY_RUN,
    events: list[dict[str, Any]] | None = None,
    evaluated_utc: datetime = QUALITY_UTC,
) -> list[dict[str, Any]]:
    """data_quality_results rows of one T8 attempt, as 04_reconcile reads them."""
    qp = params(p.profile, p.batch_id, run_id, _mapping(p))
    report = qs.evaluate(
        qp, quality_evidence(result, qp, variant, events), evaluated_utc
    )
    return [{k: r[k] for k in rs.QUALITY_FIELDS} for r in report.rows]


def _mapping(p: ss.SilverParameters) -> str:
    return json.dumps({role: p.schemas[role] for role in ss.SCHEMA_ROLES})


def recon_evidence(
    result: ss.SilverResult,
    p: ss.SilverParameters,
    variant: str = "clean",
    quality: list[dict[str, Any]] | None = None,
    events: list[dict[str, Any]] | None = None,
) -> rs.ReconcileEvidence:
    events = events if events is not None else silver_events(result, p, variant)
    return rs.ReconcileEvidence(
        deliveries=delivery_events(result, p.batch_id, p.profile, variant),
        silver_events=events,
        quality_rows=(
            quality
            if quality is not None
            else quality_rows(result, p, variant, events=events)
        ),
        schema_problems={n: [] for n in (*result.tables, ss.QUARANTINE_TABLE)},
    )


def reconcile(
    result: ss.SilverResult,
    p: ss.SilverParameters,
    ev: rs.ReconcileEvidence,
    tables: dict[str, list[dict[str, Any]]] | None = None,
) -> rs.ReconcileReport:
    """What 04_reconcile does: upstream checks, then measure only if they pass."""
    upstream = rs.check_upstream(p, ev)
    facts = None
    if upstream.ok:
        source = tables or result.tables
        facts = rs.measure(
            {d: source[d] for d in rs.compared_datasets(p)},
            result.quarantine,
            p.batch_id,
        )
    return rs.evaluate(p, upstream, facts, RECON_UTC)


def outcome(report: rs.ReconcileReport, rule: str) -> dict[str, Any]:
    (row,) = [r for r in report.rule_rows if r["rule_code"] == rule]
    return row


def found(report: rs.ReconcileReport) -> set[tuple[str, str]]:
    return {(r["rule_code"], r["document_id"]) for r in report.findings}


def full_inputs(**datasets: list[dict[str, Any]]) -> dict:
    """A valid one-document full batch (every dataset nonempty) plus changes."""
    rows = {
        "departments": [dep()],
        "employees": [emp()],
        "documents": [doc()],
        "document_versions": [ver("V1")],
        "records": [rec()],
        "document_activities": [
            act("A1"),
            act("A2", activity_type="APPROVED", activity_timestamp=T2),
        ],
    }
    rows.update(datasets)
    return batch(**rows)


def full_case(**datasets: list[dict[str, Any]]):
    p = params("small", "b1", RECON_RUN)
    result = silver(full_inputs(**datasets), ALL)
    return p, result


def facts_of(result: ss.SilverResult, batch_id: str = "b1") -> rs.ReconcileFacts:
    return rs.measure(
        {d: result.tables[d] for d in COMPARED}, result.quarantine, batch_id
    )


def rules_found(facts: rs.ReconcileFacts) -> set[tuple[str, str]]:
    return {(f["rule_code"], f["document_id"]) for f in facts.findings}


# --- Rule catalogue -------------------------------------------------------------------


def test_preconditions_block_and_findings_are_for_review() -> None:
    assert rs.PRECONDITIONS == (
        "SILVER_RUN_EVIDENCE",
        "QUALITY_GATE_EVIDENCE",
        "SNAPSHOT_ALIGNMENT",
        "ONE_CURRENT_RECORD",
    )
    # Section 20 outcomes, plus the quarantined counterparts reported separately.
    assert rs.FINDING_RULES == (
        "ARCHIVE_CONFLICT",
        "MISSING_RMS",
        "QUARANTINED_RMS",
        "MISSING_DMS",
        "QUARANTINED_DMS",
        "VERSION_MISMATCH",
        "INVALID_SEQUENCE",
    )
    assert {rs.RULES[c].severity for c in rs.PRECONDITIONS} == {rs.BLOCKING}
    assert {rs.RULES[c].severity for c in rs.FINDING_RULES} == {rs.WARNING}


def test_demo_mode_compares_nothing_and_full_mode_everything() -> None:
    demo, small = params("demo"), params("small")
    assert rs.active_rules(demo) == () and rs.compared_datasets(demo) == ()
    assert rs.active_rules(small) == rs.FINDING_RULES
    assert rs.compared_datasets(small) == COMPARED


def test_tables_follow_the_section_20_contract() -> None:
    names = [n for n, _ in rs.RESULT_COLUMNS]
    for required in ("run_id", "document_id", "rule_code", "severity"):
        assert required in names
    assert "detected_utc" in names and rs.RESULT_KEY == (
        "run_id",
        "document_id",
        "rule_code",
    )
    # Both values are kept when DMS and RMS disagree.
    assert {"dms_document_status", "rms_archive_status"} <= set(names)
    assert rs.RUN_KEY == ("run_id", "rule_code", "status")
    p = params("small", "b1", RECON_RUN)
    assert rs.results_table(p) == "`workspace`.`silver_small`.`reconciliation_results`"
    assert rs.runs_table(p) == "`workspace`.`audit`.`reconciliation_runs`"


# --- Fixtures through the real chain --------------------------------------------------


@pytest.fixture(scope="module")
def demo_state(demo_dir: Path, tmp_path_factory: pytest.TempPathFactory):
    from tests.unit.ingestion_support import SETTINGS

    batch_dir = extract_batch(
        ExtractionRequest(
            profile="demo",
            output_dir=tmp_path_factory.mktemp("reconcile-demo"),
            source_dir=demo_dir.parent,
            batch_id="demo-batch",
        ),
        mysql_settings=SETTINGS,
        mysql_connect=FakeConnector(tables_from_fixture(demo_dir / "clean")),
        clock=lambda: AS_OF,
    ).batch_dir
    return silver(bronze_inputs(batch_dir, DEMO), DEMO)


@pytest.fixture(scope="module")
def faulty_state(small_dir: Path, tmp_path_factory: pytest.TempPathFactory):
    return _full(small_dir, tmp_path_factory, "faulty")


@pytest.fixture(scope="module")
def clean_state(small_dir: Path, tmp_path_factory: pytest.TempPathFactory):
    return _full(small_dir, tmp_path_factory, "clean")


def test_demo_completes_with_every_comparison_skipped(demo_state) -> None:
    p = params("demo", "demo-batch", RECON_RUN)
    report = reconcile(demo_state, p, recon_evidence(demo_state, p))
    assert report.status == rs.COMPLETED and report.findings == []
    assert outcome(report, "SILVER_RUN_EVIDENCE")["status"] == rs.PASS
    gate = outcome(report, "QUALITY_GATE_EVIDENCE")
    # The three ownership warnings of the demo do not block reconciliation.
    assert gate["status"] == rs.PASS and "3 warning(s) do not block" in gate["detail"]
    for code in ("SNAPSHOT_ALIGNMENT", "ONE_CURRENT_RECORD", *rs.FINDING_RULES):
        assert outcome(report, code)["status"] == rs.SKIPPED
    # Absent RMS, versions and WMS never become MISSING_RMS or mismatches.
    assert report.event(rs.COMPLETED, RECON_UTC, report.detail)["detail"] == (
        "0 finding(s) for 0 document(s)"
    )


def test_clean_full_fixture_reconciles_without_findings(clean_state) -> None:
    _, result = clean_state
    p = params("small", "full-clean", RECON_RUN)
    report = reconcile(result, p, recon_evidence(result, p, "clean"))
    assert report.status == rs.COMPLETED and report.findings == []
    for code in (*rs.PRECONDITIONS, *rs.FINDING_RULES):
        assert outcome(report, code)["status"] == rs.PASS, code
    assert outcome(report, "ARCHIVE_CONFLICT")["evaluated"] == 1000
    assert (
        "105 compatible EXPIRED/ARCHIVED"
        in outcome(report, "ARCHIVE_CONFLICT")["detail"]
    )


def test_faulty_full_fixture_finds_exactly_the_injected_keys(
    faulty_state, small_expected_errors: dict[str, Any]
) -> None:
    _, result = faulty_state
    p = params("small", "full-faulty", RECON_RUN)
    report = reconcile(result, p, recon_evidence(result, p, "faulty"))
    faults = {
        f["expected_rule"]: f
        for f in small_expected_errors["faults"]
        if f["variant"] == "faulty"
    }
    assert report.status == rs.COMPLETED
    assert found(report) == {
        ("MISSING_RMS", faults["MISSING_RMS"]["document_id"]),
        ("MISSING_DMS", faults["MISSING_DMS"]["document_id"]),
        ("ARCHIVE_CONFLICT", faults["ARCHIVE_CONFLICT"]["document_id"]),
        # Secondary effect of the invalid date: a quarantined counterpart.
        ("QUARANTINED_RMS", faults["INVALID_DATE"]["document_id"]),
    }
    # The approved fixture keys (seed 42, reference date 2026-12-30).
    assert found(report) == {
        ("MISSING_RMS", "DOC000010"),
        ("MISSING_DMS", "DOC001001"),
        ("ARCHIVE_CONFLICT", "DOC000014"),
        ("QUARANTINED_RMS", "DOC000007"),
    }
    by_rule = {r["rule_code"]: r for r in report.findings}
    conflict = by_rule["ARCHIVE_CONFLICT"]
    assert (conflict["dms_document_status"], conflict["rms_archive_status"]) == (
        "ACTIVE",
        "ARCHIVED",
    )
    held = by_rule["QUARANTINED_RMS"]
    assert held["counterpart_dataset"] == "records"
    assert held["counterpart_keys"] == [faults["INVALID_DATE"]["affected_id"]]
    assert held["counterpart_reasons"] == [ss.INVALID_DATE]
    orphan = by_rule["MISSING_DMS"]
    assert orphan["record_id"] == faults["MISSING_DMS"]["affected_id"]
    # T7/T8 findings that are not T9 issues: the version gap (no mismatch),
    # the collapsed duplicate event and the owner flags.
    assert outcome(report, "VERSION_MISMATCH")["status"] == rs.PASS
    assert outcome(report, "INVALID_SEQUENCE")["status"] == rs.PASS
    gap = faults["VERSION_GAP"]["document_id"]
    assert all(r["document_id"] != gap for r in report.findings)
    assert outcome(report, "QUALITY_GATE_EVIDENCE")["detail"].endswith(
        "5 warning(s) do not block"
    )
    assert outcome(report, "INVALID_SEQUENCE")["evaluated"] == 983  # decisions
    assert report.detail == "4 finding(s) for 4 document(s)"


def test_faulty_replay_gives_the_same_findings_under_a_new_attempt(
    faulty_state,
) -> None:
    inputs, first = faulty_state
    p = params("small", "full-faulty", RECON_RUN)
    before = reconcile(first, p, recon_evidence(first, p, "faulty"))
    # Identical Silver replay, then a new quality attempt for it.
    replay = silver(inputs, ALL, first, run_id=SILVER_REPLAY)
    events = silver_events(first, p, "faulty") + silver_events(
        replay, p, "faulty", SILVER_REPLAY, EVENT_UTC + timedelta(hours=1)
    )
    quality = quality_rows(first, p, "faulty") + quality_rows(
        replay,
        p,
        "faulty",
        QUALITY_REPLAY,
        events,
        QUALITY_UTC + timedelta(hours=1),
    )
    p2 = params("small", "full-faulty", RECON_REPLAY)
    after = reconcile(replay, p2, recon_evidence(replay, p2, "faulty", quality, events))
    assert after.status == rs.COMPLETED
    assert after.base["silver_run_id"] == SILVER_REPLAY
    assert after.base["quality_run_id"] == QUALITY_REPLAY

    def shape(report):
        skip = {"run_id", "silver_run_id", "quality_run_id"}
        return [{k: v for k, v in r.items() if k not in skip} for r in report.findings]

    assert shape(after) == shape(before)
    assert {r["run_id"] for r in before.findings} == {RECON_RUN}
    assert {r["run_id"] for r in after.findings} == {RECON_REPLAY}


# --- DMS and RMS ----------------------------------------------------------------------


def test_archive_conflicts_in_both_directions() -> None:
    _, result = full_case(
        documents=[doc("DOC1"), doc("DOC2", document_status="ARCHIVED")],
        records=[
            rec("R1", "DOC1", archive_status="ARCHIVED"),
            rec("R2", "DOC2", archive_status="ACTIVE"),
        ],
        document_versions=[ver("V1", "DOC1"), ver("V2", "DOC2")],
    )
    facts = facts_of(result)
    assert rules_found(facts) == {
        ("ARCHIVE_CONFLICT", "DOC1"),
        ("ARCHIVE_CONFLICT", "DOC2"),
    }
    values = {
        f["document_id"]: (f["dms_document_status"], f["rms_archive_status"])
        for f in facts.findings
    }
    assert values == {"DOC1": ("ACTIVE", "ARCHIVED"), "DOC2": ("ARCHIVED", "ACTIVE")}


def test_expired_and_archived_is_compatible() -> None:
    _, result = full_case(
        documents=[doc(document_status="EXPIRED")],
        records=[rec(archive_status="ARCHIVED")],
    )
    facts = facts_of(result)
    assert facts.findings == []
    assert facts.notes[rs.COMPATIBLE_PAIRS] == 1


@pytest.mark.parametrize("status", ["ACTIVE", "ARCHIVED", "EXPIRED"])
def test_missing_required_registration(status: str) -> None:
    _, result = full_case(
        documents=[doc("DOC1"), doc("DOC2", document_status=status)],
        document_versions=[ver("V1", "DOC1"), ver("V2", "DOC2")],
    )
    facts = facts_of(result)
    assert rules_found(facts) == {("MISSING_RMS", "DOC2")}
    (row,) = facts.findings
    assert (row["dms_document_status"], row["record_id"]) == (status, None)


@pytest.mark.parametrize("status", ["DRAFT", "PENDING"])
def test_draft_and_pending_registration_is_optional(status: str) -> None:
    _, result = full_case(
        documents=[doc("DOC1"), doc("DOC2", document_status=status)],
        document_versions=[ver("V1", "DOC1"), ver("V2", "DOC2")],
    )
    facts = facts_of(result)
    assert facts.findings == []
    assert facts.notes[rs.OPTIONAL_ABSENT] == 1


def test_quarantined_optional_registration_is_no_finding() -> None:
    _, result = full_case(
        documents=[doc("DOC1"), doc("DOC2", document_status="DRAFT")],
        records=[rec("R1", "DOC1"), rec("R2", "DOC2", retention_end_date="2027-02-30")],
        document_versions=[ver("V1", "DOC1"), ver("V2", "DOC2")],
    )
    facts = facts_of(result)
    assert facts.findings == [] and facts.notes[rs.OPTIONAL_ABSENT] == 1


def test_lifecycle_pairs_without_a_section_20_outcome_are_not_judged() -> None:
    _, result = full_case(
        documents=[doc(document_status="DRAFT")],
        records=[rec(archive_status="ARCHIVED")],
    )
    assert facts_of(result).findings == []


def test_rms_only_orphan_is_missing_dms() -> None:
    _, result = full_case(records=[rec("R1", "DOC1"), rec("R9", "DOC9")])
    facts = facts_of(result)
    assert rules_found(facts) == {("MISSING_DMS", "DOC9")}
    (row,) = facts.findings
    assert (row["record_id"], row["rms_archive_status"]) == ("R9", "ACTIVE")


def test_quarantined_rms_counterpart_is_not_an_absent_registration() -> None:
    _, result = full_case(
        documents=[doc("DOC1"), doc("DOC2")],
        records=[rec("R1", "DOC1"), rec("R2", "DOC2", retention_end_date="2027-02-30")],
        document_versions=[ver("V1", "DOC1"), ver("V2", "DOC2")],
    )
    before = copy.deepcopy(result.quarantine)
    facts = facts_of(result)
    assert rules_found(facts) == {("QUARANTINED_RMS", "DOC2")}
    (row,) = facts.findings
    assert row["counterpart_keys"] == ["R2"]
    assert row["counterpart_reasons"] == [ss.INVALID_DATE]
    assert result.quarantine == before  # the quarantine evidence is untouched


def test_quarantined_dms_counterpart_is_not_an_orphan() -> None:
    _, result = full_case(
        documents=[doc("DOC1"), doc("DOC2", document_status="RETIRED")],
        records=[rec("R1", "DOC1"), rec("R2", "DOC2")],
    )
    facts = facts_of(result)
    assert rules_found(facts) == {("QUARANTINED_DMS", "DOC2")}
    (row,) = facts.findings
    assert (row["record_id"], row["counterpart_dataset"]) == ("R2", "documents")
    assert row["counterpart_reasons"] == [ss.INVALID_STATUS]


def test_quarantine_of_another_batch_is_not_a_counterpart() -> None:
    _, result = full_case(
        documents=[doc("DOC1"), doc("DOC2")],
        records=[rec("R1", "DOC1"), rec("R2", "DOC2", retention_end_date="2027-02-30")],
        document_versions=[ver("V1", "DOC1"), ver("V2", "DOC2")],
    )
    for row in result.quarantine:
        row["batch_id"] = "older-batch"
    assert rules_found(facts_of(result)) == {("MISSING_RMS", "DOC2")}


def test_payload_document_id_reads_every_payload_format() -> None:
    line = {"original_payload": '{"record_id": "R1", "document_id": "  DOC7 "}'}
    assert rs.payload_document_id(line) == "DOC7"
    assert rs.payload_document_id({"original_payload": "not json"}) is None
    assert rs.payload_document_id({"original_payload": "[1, 2]"}) is None
    assert rs.payload_document_id({"original_payload": '{"document_id": ""}'}) is None
    assert rs.payload_document_id({"original_payload": None}) is None


# --- Versions -------------------------------------------------------------------------


def test_current_version_mismatch_is_reported_with_both_values() -> None:
    _, result = full_case(
        documents=[doc(current_version=3)],
        document_versions=[ver("V1", number=1), ver("V2", number=2)],
    )
    facts = facts_of(result)
    assert rules_found(facts) == {("VERSION_MISMATCH", "DOC1")}
    (row,) = facts.findings
    assert (row["dms_current_version"], row["max_version_number"]) == (3, 2)


def test_version_gap_without_mismatch_is_not_a_reconciliation_issue() -> None:
    _, result = full_case(
        documents=[doc(current_version=4)],
        document_versions=[
            ver("V1", number=1),
            ver("V3", number=3),
            ver("V4", number=4),
        ],
    )
    assert facts_of(result).findings == []


def test_document_without_valid_versions_is_a_mismatch() -> None:
    _, result = full_case(
        documents=[doc("DOC1"), doc("DOC2")],
        records=[rec("R1", "DOC1"), rec("R2", "DOC2")],
        document_versions=[ver("V1", "DOC1"), ver("V2", "DOC2", number=0)],
    )
    facts = facts_of(result)  # V2 is quarantined (nonpositive version)
    assert rules_found(facts) == {("VERSION_MISMATCH", "DOC2")}
    assert facts.findings[0]["max_version_number"] is None


# --- Workflow sequences ---------------------------------------------------------------


def _at(minute: int) -> str:
    return f"2026-01-01T00:{minute:02d}:00.000000Z"


def _event(i: str, kind: str, workflow: str | None, minute: int, document="DOC1"):
    return act(
        i,
        document_id=document,
        activity_type=kind,
        workflow_id=workflow,
        activity_timestamp=_at(minute),
    )


def sequence_findings(*events: dict[str, Any]) -> list[dict[str, Any]]:
    _, result = full_case(document_activities=list(events))
    return facts_of(result).findings


def test_valid_submission_and_approval() -> None:
    assert (
        sequence_findings(
            _event("A1", "SUBMITTED", "WF1", 1),
            _event("A2", "VIEWED", None, 2),
            _event("A3", "APPROVED", "WF1", 3),
        )
        == []
    )


def test_approval_without_submission_is_invalid() -> None:
    (row,) = sequence_findings(_event("A1", "APPROVED", "WF1", 1))
    assert (row["rule_code"], row["workflow_ids"], row["activity_ids"]) == (
        "INVALID_SEQUENCE",
        ["WF1"],
        ["A1"],
    )


def test_approval_before_its_submission_is_invalid() -> None:
    (row,) = sequence_findings(
        _event("A1", "APPROVED", "WF1", 1), _event("A2", "SUBMITTED", "WF1", 2)
    )
    assert row["activity_ids"] == ["A1"]


def test_submission_in_another_workflow_does_not_pair() -> None:
    (row,) = sequence_findings(
        _event("A1", "SUBMITTED", "WF1", 1), _event("A2", "APPROVED", "WF2", 2)
    )
    assert (row["workflow_ids"], row["activity_ids"]) == (["WF2"], ["A2"])


def test_submission_of_another_document_does_not_pair() -> None:
    findings = sequence_findings(
        _event("A1", "SUBMITTED", "WF1", 1, document="DOC1"),
        _event("A2", "APPROVED", "WF1", 2, document="DOC2"),
    )
    sequences = [f for f in findings if f["rule_code"] == "INVALID_SEQUENCE"]
    assert [f["document_id"] for f in sequences] == ["DOC2"]


def test_resubmission_under_a_new_workflow_is_valid() -> None:
    assert (
        sequence_findings(
            _event("A1", "SUBMITTED", "WF1", 1),
            _event("A2", "REJECTED", "WF1", 2),
            _event("A3", "SUBMITTED", "WF2", 3),
            _event("A4", "APPROVED", "WF2", 4),
        )
        == []
    )


def test_second_decision_in_one_workflow_is_a_conflicting_sequence() -> None:
    (row,) = sequence_findings(
        _event("A1", "SUBMITTED", "WF1", 1),
        _event("A2", "REJECTED", "WF1", 2),
        _event("A3", "APPROVED", "WF1", 3),
    )
    assert row["activity_ids"] == ["A3"]


def test_decision_without_a_workflow_is_invalid() -> None:
    (row,) = sequence_findings(_event("A1", "APPROVED", None, 1))
    assert (row["workflow_ids"], row["activity_ids"]) == ([], ["A1"])


def test_equal_timestamps_are_ordered_by_activity_id() -> None:
    assert (
        sequence_findings(
            _event("A1", "SUBMITTED", "WF1", 1), _event("A2", "APPROVED", "WF1", 1)
        )
        == []
    )
    (row,) = sequence_findings(
        _event("A2", "SUBMITTED", "WF1", 1), _event("A1", "APPROVED", "WF1", 1)
    )
    assert row["activity_ids"] == ["A1"]


def test_invalid_workflows_of_one_document_are_one_finding() -> None:
    (row,) = sequence_findings(
        _event("A1", "APPROVED", "WF1", 1), _event("A2", "REJECTED", "WF2", 2)
    )
    assert (row["workflow_ids"], row["activity_ids"]) == (["WF1", "WF2"], ["A1", "A2"])


# --- Several issues, determinism and the probe ----------------------------------------


def test_probe_state_fires_every_rule_and_keeps_several_issues_per_document() -> None:
    tables, quarantine = rs.probe_state()
    facts = rs.measure(tables, quarantine, ss.PROBE_BATCH)
    assert rules_found(facts) == {
        ("ARCHIVE_CONFLICT", "PK02"),
        ("ARCHIVE_CONFLICT", "PK03"),
        ("MISSING_RMS", "PK05"),
        ("QUARANTINED_RMS", "PK08"),
        ("MISSING_DMS", "PK99"),
        ("QUARANTINED_DMS", "PK09"),
        ("VERSION_MISMATCH", "PK10"),
        ("VERSION_MISMATCH", "PK12"),
        ("INVALID_SEQUENCE", "PK02"),
        ("INVALID_SEQUENCE", "PK04"),
        ("INVALID_SEQUENCE", "PK05"),
        ("INVALID_SEQUENCE", "PK06"),
        ("INVALID_SEQUENCE", "PK10"),
    }
    assert {f["rule_code"] for f in facts.findings} == set(rs.FINDING_RULES)
    assert facts.notes == {rs.OPTIONAL_ABSENT: 2, rs.COMPATIBLE_PAIRS: 1}
    # The alignment measure fails somewhere in the probe too.
    assert facts.foreign["document_activities"].samples == ("PA03",)


def test_several_distinct_issues_of_one_document_are_separate_rows() -> None:
    _, result = full_case(
        documents=[doc(current_version=2)],
        records=[rec(archive_status="ARCHIVED")],
        document_activities=[_event("A1", "APPROVED", "WF1", 1)],
    )
    p = params("small", "b1", RECON_RUN)
    report = reconcile(result, p, recon_evidence(result, p))
    assert report.status == rs.COMPLETED
    assert found(report) == {
        ("ARCHIVE_CONFLICT", "DOC1"),
        ("VERSION_MISMATCH", "DOC1"),
        ("INVALID_SEQUENCE", "DOC1"),
    }
    assert report.detail == "3 finding(s) for 1 document(s)"


def test_findings_are_deterministic_and_unique_per_attempt(faulty_state) -> None:
    _, result = faulty_state
    p = params("small", "full-faulty", RECON_RUN)
    ev = recon_evidence(result, p, "faulty")
    first, second = reconcile(result, p, ev), reconcile(result, p, ev)
    assert first.findings == second.findings
    assert first.rule_rows == second.rule_rows
    keys = [tuple(r[k] for k in rs.RESULT_KEY) for r in first.findings]
    assert len(keys) == len(set(keys)) and keys == sorted(
        keys, key=lambda k: (k[2], k[1])
    )


# --- Preconditions: Silver run and quality gate ---------------------------------------


def valid_case():
    p, result = full_case()
    return p, result, recon_evidence(result, p)


def test_valid_case_completes() -> None:
    p, result, ev = valid_case()
    report = reconcile(result, p, ev)
    assert report.status == rs.COMPLETED and report.findings == []


def blocked(report: rs.ReconcileReport, *failing: str) -> None:
    assert report.status == rs.BLOCKED and report.findings == []
    assert [
        r["rule_code"] for r in report.blocking() if r["status"] == rs.FAIL
    ] == list(failing)
    for code in rs.FINDING_RULES:
        assert outcome(report, code)["status"] == rs.NOT_EVALUATED


def test_missing_silver_run_blocks() -> None:
    p, result, ev = valid_case()
    ev.silver_events = []
    report = reconcile(result, p, ev)
    blocked(report, "SILVER_RUN_EVIDENCE")
    assert outcome(report, "QUALITY_GATE_EVIDENCE")["status"] == rs.NOT_EVALUATED


@pytest.mark.parametrize("final", [ss.FAILED, None])
def test_failed_or_unfinished_silver_run_blocks(final) -> None:
    p, result = full_case()
    events = silver_events(result, p, "clean", final=final)
    report = reconcile(result, p, recon_evidence(result, p, events=events, quality=[]))
    blocked(report, "SILVER_RUN_EVIDENCE")


def test_missing_quality_evidence_blocks() -> None:
    p, result, ev = valid_case()
    ev.quality_rows = None  # no data_quality_results table
    report = reconcile(result, p, ev)
    blocked(report, "QUALITY_GATE_EVIDENCE")
    assert "run 03_quality" in outcome(report, "QUALITY_GATE_EVIDENCE")["detail"]
    ev.quality_rows = []  # a table without an attempt for this namespace
    blocked(reconcile(result, p, ev), "QUALITY_GATE_EVIDENCE")


def _failing_quality(result, p) -> list[dict[str, Any]]:
    broken = copy.deepcopy(result)
    broken.tables["documents"].append(dict(broken.tables["documents"][0]))
    rows = quality_rows(broken, p, "clean", QUALITY_REPLAY)
    for row in rows:
        row["evaluated_utc"] = QUALITY_UTC + timedelta(hours=1)
    return rows


def test_failed_quality_gate_blocks() -> None:
    p, result = full_case()
    failing = _failing_quality(result, p)
    gate = next(r for r in failing if r["rule_code"] == "QUALITY_GATE")
    assert gate["status"] == rs.FAIL
    report = reconcile(result, p, recon_evidence(result, p, quality=failing))
    blocked(report, "QUALITY_GATE_EVIDENCE")
    assert "quality gate FAIL" in outcome(report, "QUALITY_GATE_EVIDENCE")["detail"]


def test_an_older_passing_attempt_is_never_used_instead() -> None:
    p, result = full_case()
    rows = quality_rows(result, p, "clean") + _failing_quality(result, p)
    report = reconcile(result, p, recon_evidence(result, p, quality=rows))
    blocked(report, "QUALITY_GATE_EVIDENCE")
    assert report.base["quality_run_id"] == QUALITY_REPLAY


def test_stale_quality_evidence_cannot_authorize_a_newer_silver_run() -> None:
    p, result = full_case()
    replay = silver(full_inputs(), ALL, result, run_id=SILVER_REPLAY)
    events = silver_events(result, p, "clean") + silver_events(
        replay, p, "clean", SILVER_REPLAY, EVENT_UTC + timedelta(hours=1)
    )
    stale = quality_rows(result, p, "clean")  # evaluated the first Silver run
    report = reconcile(
        replay, p, recon_evidence(replay, p, quality=stale, events=events)
    )
    blocked(report, "QUALITY_GATE_EVIDENCE")
    assert "stale evidence" in outcome(report, "QUALITY_GATE_EVIDENCE")["detail"]
    fresh = stale + quality_rows(
        replay, p, "clean", QUALITY_REPLAY, events, QUALITY_UTC + timedelta(hours=2)
    )
    report = reconcile(
        replay, p, recon_evidence(replay, p, quality=fresh, events=events)
    )
    assert report.status == rs.COMPLETED
    assert report.base["quality_run_id"] == QUALITY_REPLAY


def test_passing_gate_with_warnings_does_not_block() -> None:
    # MISSING_OWNER and OWNER_COMPLETENESS: two T8 warnings, no blocking failure.
    p, result = full_case(documents=[doc(owner_id=None)])
    report = reconcile(result, p, recon_evidence(result, p))
    gate = outcome(report, "QUALITY_GATE_EVIDENCE")
    assert gate["status"] == rs.PASS and report.status == rs.COMPLETED
    assert gate["detail"].endswith("2 warning(s) do not block")


@pytest.mark.parametrize(
    "field, value",
    [
        ("batch_id", "another-batch"),
        ("profile", "scale"),
        ("variant", "faulty"),
        ("reporting_date", date(2026, 12, 31)),
    ],
)
def test_quality_attempt_of_another_scenario_blocks(field: str, value: Any) -> None:
    p, result = full_case()
    rows = [dict(r, **{field: value}) for r in quality_rows(result, p, "clean")]
    report = reconcile(result, p, recon_evidence(result, p, quality=rows))
    blocked(report, "QUALITY_GATE_EVIDENCE")
    assert field in outcome(report, "QUALITY_GATE_EVIDENCE")["detail"]


def test_reporting_date_widget_must_match_the_quality_attempt() -> None:
    p, result = full_case()
    rows = quality_rows(result, p, "clean")
    later = ss.SilverParameters(
        p.catalog, p.schemas, p.profile, p.batch_id, date(2027, 1, 31), p.run_id
    )
    blocked(reconcile(result, later, recon_evidence(result, p, quality=rows)),
            "QUALITY_GATE_EVIDENCE")  # fmt: skip


def test_attempt_with_inconsistent_rows_blocks() -> None:
    p, result = full_case()
    rows = quality_rows(result, p, "clean")
    rows[0]["silver_run_id"] = "9" * 32
    blocked(
        reconcile(result, p, recon_evidence(result, p, quality=rows)),
        "QUALITY_GATE_EVIDENCE",
    )


def test_demo_and_small_namespaces_stay_isolated(demo_state, faulty_state) -> None:
    demo = params("demo", "demo-batch", RECON_RUN)
    small = params("small", "full-faulty", RECON_RUN)
    assert demo.namespace != small.namespace
    _, faulty = faulty_state
    # The small batch's quality rows say nothing about the demo namespace.
    rows = quality_rows(faulty, small, "faulty")
    report = reconcile(demo_state, demo, recon_evidence(demo_state, demo, quality=rows))
    blocked_rules = [r["rule_code"] for r in report.blocking()]
    assert blocked_rules == ["QUALITY_GATE_EVIDENCE"]
    assert report.findings == []


# --- Preconditions: snapshot alignment and one current record -------------------------


def _alignment(report: rs.ReconcileReport) -> str:
    return outcome(report, "SNAPSHOT_ALIGNMENT")["detail"]


def test_empty_required_snapshot_blocks_before_absences_are_judged() -> None:
    p, result, ev = valid_case()
    for event in ev.silver_events:
        if event["dataset"] == "records" and event["status"] == ss.COMPLETED:
            event["received"] = 0
    report = reconcile(result, p, ev)
    blocked(report, "SNAPSHOT_ALIGNMENT")
    assert "records: empty full snapshot" in _alignment(report)


def test_missing_or_unfinished_delivery_blocks() -> None:
    p, result, ev = valid_case()
    ev.deliveries = [d for d in ev.deliveries if d["dataset"] != "records"]
    blocked(reconcile(result, p, ev), "SNAPSHOT_ALIGNMENT")
    p, result, ev = valid_case()
    ev.deliveries = [
        d
        for d in ev.deliveries
        if not (d["dataset"] == "document_activities" and d["status"] == bs.COMPLETED)
    ]
    report = reconcile(result, p, ev)
    blocked(report, "SNAPSHOT_ALIGNMENT")
    assert "never completed" in _alignment(report)


def test_silver_count_below_the_manifest_blocks() -> None:
    p, result, ev = valid_case()
    for event in ev.deliveries:
        if event["dataset"] == "records":
            event["manifest_row_count"] += 1
            if event["loaded_row_count"] is not None:
                event["loaded_row_count"] += 1
    report = reconcile(result, p, ev)
    blocked(report, "SNAPSHOT_ALIGNMENT")
    assert "records: Silver received 1 of 2 delivered rows" in _alignment(report)


def test_delayed_feed_from_another_snapshot_blocks() -> None:
    p, result, ev = valid_case()
    for event in ev.deliveries:
        if event["dataset"] == "records":
            event["as_of_utc"] = "2026-12-29T10:15:00Z"
    report = reconcile(result, p, ev)
    blocked(report, "SNAPSHOT_ALIGNMENT")
    assert "not one snapshot" in _alignment(report)
    assert "records as of 2026-12-29T10:15:00Z" in _alignment(report)


def test_current_rows_of_another_delivery_block() -> None:
    p, result, ev = valid_case()
    tables = copy.deepcopy(result.tables)
    tables["records"][0]["batch_id"] = "older-batch"
    report = reconcile(result, p, ev, tables)
    blocked(report, "SNAPSHOT_ALIGNMENT")
    assert "records: 1 current rows come from another delivery (e.g. R1)" in (
        _alignment(report)
    )


@pytest.mark.parametrize("table", ["records", ss.QUARANTINE_TABLE])
def test_missing_compared_table_or_quarantine_blocks(table: str) -> None:
    p, result, ev = valid_case()
    ev.schema_problems[table] = [ss.MISSING_TABLE]
    blocked(reconcile(result, p, ev), "SNAPSHOT_ALIGNMENT")


@pytest.mark.parametrize("dataset", ["documents", "records"])
def test_repeated_document_ids_block(dataset: str) -> None:
    p, result, ev = valid_case()
    tables = copy.deepcopy(result.tables)
    repeated = dict(tables[dataset][0])  # same document_id
    if dataset == "records":
        repeated["record_id"] = "R2"
    tables[dataset].append(repeated)
    report = reconcile(result, p, ev, tables)
    blocked(report, "ONE_CURRENT_RECORD")
    assert (
        f"{dataset}: 2 rows share a document_id (DOC1)"
        in outcome(report, "ONE_CURRENT_RECORD")["detail"]
    )


# --- Run records ----------------------------------------------------------------------


def test_result_and_run_rows_match_their_tables() -> None:
    tables, quarantine = rs.probe_state()
    p = params("small", ss.PROBE_BATCH, RECON_RUN)
    for row in tables["document_activities"]:
        row["batch_id"] = ss.PROBE_BATCH
    upstream = rs.Upstream(
        qs.SilverRun(SILVER_RUN),
        rs.QualityAttempt(QUALITY_RUN),
        {"profile": "small", "variant": "faulty", "mode": bs.FULL_MODE},
        (),
    )
    report = rs.evaluate(p, upstream, rs.measure(tables, quarantine, ss.PROBE_BATCH),
                         RECON_UTC)  # fmt: skip
    assert report.status == rs.COMPLETED and len(report.findings) == 13
    result_names = [n for n, _ in rs.RESULT_COLUMNS]
    for row in report.findings:
        assert list(row) == result_names
        assert row["detected_utc"] == RECON_UTC and row["severity"] == rs.WARNING
        assert row["detail"]
    run_names = [n for n, _ in rs.RUN_COLUMNS]
    for row in [*report.rule_rows, report.event(rs.STARTED, RECON_UTC)]:
        assert list(row) == run_names
    assert [r["rule_code"] for r in report.rule_rows] == [
        *rs.PRECONDITIONS,
        *rs.FINDING_RULES,
    ]


def test_zero_findings_completed_is_distinct_from_blocked_and_unfinished() -> None:
    p, result, ev = valid_case()
    done = reconcile(result, p, ev)
    assert done.status == rs.COMPLETED and done.findings == []
    assert done.event(rs.COMPLETED, RECON_UTC, done.detail)["status"] == rs.COMPLETED
    assert {r["status"] for r in done.rule_rows} == {rs.PASS}
    ev.quality_rows = None
    stopped = reconcile(result, p, ev)
    assert stopped.status == rs.BLOCKED
    # Later preconditions are NOT_EVALUATED: nothing was compared.
    assert stopped.detail == (
        "blocked by QUALITY_GATE_EVIDENCE, SNAPSHOT_ALIGNMENT, ONE_CURRENT_RECORD"
    )
    # An attempt that never finished has STARTED only: no COMPLETED row.
    started = done.event(rs.STARTED, RECON_UTC)
    assert (started["rule_code"], started["status"]) == (rs.ALL, rs.STARTED)


def test_blocked_attempt_records_reasons_and_no_counts_for_findings() -> None:
    p, result, ev = valid_case()
    ev.silver_events = []
    report = reconcile(result, p, ev)
    rows = {r["rule_code"]: r for r in report.rule_rows}
    assert rows["SILVER_RUN_EVIDENCE"]["issues"] == 1
    for code in rs.FINDING_RULES:
        assert rows[code]["evaluated"] is None and rows[code]["issues"] is None


# --- Preflight ------------------------------------------------------------------------


class FakeStore:
    def __init__(self, tables=None, deliveries=None, runs=None) -> None:
        self.tables = tables or {}
        self.deliveries = deliveries or []
        self.runs = runs or set()

    def table_problems(self, name: str, expected) -> list[str]:
        return self.tables.get(name, [ss.MISSING_TABLE])

    def saved_deliveries(self, batch_id: str) -> list[dict[str, Any]]:
        return [d for d in self.deliveries if d["batch_id"] == batch_id]

    def reconcile_run_ids(self) -> set[str]:
        return self.runs


def preflight(raw_overrides=None, store=None, namespace_ok=True):
    raw = {
        "catalog": "workspace",
        "schema_mapping": '{"bronze": "bronze", "silver": "silver_small", '
        '"audit": "audit"}',
        "profile": "small",
        "batch_id": "b1",
        "reporting_date": "2026-12-30",
        "table_prefix": "",
        "run_id": RECON_RUN,
        **(raw_overrides or {}),
    }
    check = bs.Check("schema.silver", rs.PASS if namespace_ok else rs.FAIL, "x")
    return rs.run_preflight(
        raw,
        spark_available=True,
        new_run_id=lambda: RECON_RUN,
        namespace_checks=lambda p: [check],
        store_factory=lambda p: store or FakeStore(),
    )


def test_preflight_passes_with_missing_evidence_recorded_later() -> None:
    params_, report = preflight()
    assert report.ok and params_ is not None
    assert sorted(report.new_tables) == [rs.RESULTS_TABLE, rs.RUNS_TABLE]


def test_preflight_refuses_invalid_widgets_and_missing_schemas() -> None:
    _, report = preflight({"reporting_date": "30/12/2026"})
    assert not report.ok
    _, report = preflight(namespace_ok=False)
    assert not report.ok


def test_preflight_refuses_incompatible_tables() -> None:
    p = params("small", "b1", RECON_RUN)
    for table in (rs.results_table(p), rs.runs_table(p), qs.quality_table(p)):
        _, report = preflight(store=FakeStore(tables={table: ["column drift"]}))
        assert not report.ok and "column drift" in report.failures()[0].detail


def test_preflight_refuses_a_reused_run_id() -> None:
    p = params("small", "b1", RECON_RUN)
    store = FakeStore(tables={rs.runs_table(p): []}, runs={RECON_RUN})
    _, report = preflight(store=store)
    assert [c.name for c in report.failures()] == ["reconcile.run_id"]


def test_preflight_refuses_a_batch_of_another_profile() -> None:
    _, result = full_case()
    deliveries = delivery_events(result, "b1", "demo", "clean")
    _, report = preflight(store=FakeStore(deliveries=deliveries))
    assert [c.name for c in report.failures()] == ["bronze.batch_identity"]
