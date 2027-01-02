"""Quality rules, gate decisions and audit rows (T8, local only).

These tests exercise ``notebooks/quality_support.py`` without Spark, Delta or
Databricks. Silver states come from the T7 reference engine:

- small synthetic batches for single rules and thresholds;
- the fixtures through the real chain: generator (T3) -> extractor (T5) ->
  Bronze reader (T6) -> Silver reference (T7) -> quality evaluation.

The evidence a Databricks run reads (delivery log, Silver run log, Bronze
counts, table schemas) is built in memory with the same row layouts. The
Spark measurements (``quality_spark.py``) are checked in Databricks by the
notebook's engine self-check, not here.
"""

from __future__ import annotations

import copy
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from ingestion.pipeline import ExtractionRequest, extract_batch
from notebooks import bronze_support as bs
from notebooks import quality_support as qs
from notebooks import silver_support as ss
from tests.unit.ingestion_support import (
    SMALL_SETTINGS,
    FakeConnector,
    api_client,
    tables_from_fixture,
)
from tests.unit.test_silver_support import (
    AS_OF,
    act,
    batch,
    bronze_inputs,
    dep,
    doc,
    emp,
    rec,
    ver,
)

SILVER_RUN, SILVER_REPLAY = "5" * 32, "6" * 32
QUALITY_RUN, QUALITY_REPLAY = "a" * 32, "b" * 32
EVENT_UTC = datetime(2027, 1, 3, 8, 0, tzinfo=UTC)
QUALITY_UTC = datetime(2027, 1, 3, 9, 0, tzinfo=UTC)
ALL = ss.DATASET_ORDER
DEMO = bs.MODE_DATASETS[bs.DEMO_MODE]
DEMO_MAPPING = '{"bronze": "bronze", "silver": "silver", "audit": "audit"}'
SMALL_MAPPING = '{"bronze": "bronze", "silver": "silver_small", "audit": "audit"}'


# --- Building evidence like a Databricks run ------------------------------------------


def params(
    profile: str = "demo",
    batch_id: str = "b1",
    run_id: str = QUALITY_RUN,
    mapping: str | None = None,
) -> ss.SilverParameters:
    raw = {
        "catalog": "workspace",
        "schema_mapping": mapping
        or (DEMO_MAPPING if profile == "demo" else SMALL_MAPPING),
        "profile": profile,
        "batch_id": batch_id,
        "reporting_date": "2026-12-30",
        "table_prefix": "",
        "run_id": run_id,
    }
    parsed, errors = ss.parse_parameters(raw, lambda: run_id)
    assert not errors, errors
    return parsed


def silver(
    inputs: dict,
    datasets: tuple[str, ...],
    existing: ss.SilverResult | None = None,
    run_id: str = SILVER_RUN,
) -> ss.SilverResult:
    return ss.run_reference(
        inputs,
        existing.tables if existing else {},
        existing.quarantine if existing else [],
        datasets,
        run_id,
        EVENT_UTC,
    )


def delivery_events(
    result: ss.SilverResult, batch_id: str, profile: str, variant: str
) -> list[dict[str, Any]]:
    mode = bs.PROFILE_MODES[profile]
    events = []
    for dataset, counts in result.accounting.items():
        base = {
            "batch_id": batch_id,
            "dataset": dataset,
            "source_system": bs.DATASETS[dataset].source_system,
            "source_file": bs.DATASETS[dataset].file_name,
            "extraction_run_id": "e" * 32,
            "profile": profile,
            "mode": mode,
            "variant": variant,
            "as_of_utc": "2027-01-01T10:15:00Z",
            "file_bytes": 100,
            "file_sha256": "0" * 64,
            "manifest_row_count": counts.received,
            "bronze_attempt_id": "f" * 32,
            "event_utc": EVENT_UTC,
        }
        events.append({**base, "status": bs.STARTED, "loaded_row_count": None})
        events.append(
            {**base, "status": bs.COMPLETED, "loaded_row_count": counts.received}
        )
    return events


def silver_events(
    result: ss.SilverResult,
    p: ss.SilverParameters,
    variant: str,
    run_id: str = SILVER_RUN,
    started: datetime = EVENT_UTC,
    final: str | None = ss.COMPLETED,
) -> list[dict[str, Any]]:
    """silver_runs rows exactly as 02_silver writes them for one run."""
    run_params = ss.SilverParameters(
        p.catalog, p.schemas, p.profile, p.batch_id, p.reporting_date, run_id
    )
    identity = {"profile": p.profile, "variant": variant, "mode": p.mode}
    events = [ss.run_event(run_params, identity, ss.RUN_ALL, ss.STARTED, started)]
    for dataset, counts in result.accounting.items():
        events.append(
            ss.run_event(
                run_params,
                identity,
                dataset,
                ss.COMPLETED,
                started + timedelta(seconds=1),
                counts,
            )
        )
    if final:
        events.append(
            ss.run_event(
                run_params, identity, ss.RUN_ALL, final, started + timedelta(seconds=2)
            )
        )
    return events


def evidence(
    result: ss.SilverResult,
    p: ss.SilverParameters,
    variant: str = "clean",
    events: list[dict[str, Any]] | None = None,
) -> qs.QualityEvidence:
    return qs.QualityEvidence(
        deliveries=delivery_events(result, p.batch_id, p.profile, variant),
        bronze_rows={d: c.received for d, c in result.accounting.items()},
        silver_events=(
            events if events is not None else silver_events(result, p, variant)
        ),
        schema_problems={n: [] for n in (*result.tables, ss.QUARANTINE_TABLE)},
        state=qs.measure_state(result.tables, result.quarantine, p.batch_id),
    )


def evaluate(
    ev: qs.QualityEvidence, p: ss.SilverParameters, **kw: Any
) -> qs.QualityReport:
    return qs.evaluate(p, ev, QUALITY_UTC, **kw)


def outcome(report: qs.QualityReport, dataset: str, rule: str) -> dict[str, Any]:
    (row,) = [
        r for r in report.rows if r["dataset"] == dataset and r["rule_code"] == rule
    ]
    return row


def statuses(report: qs.QualityReport) -> Counter:
    return Counter(r["status"] for r in report.rows)


def not_passing(report: qs.QualityReport) -> dict[tuple[str, str], str]:
    return {
        (r["dataset"], r["rule_code"]): r["status"]
        for r in report.rows
        if r["status"] not in (qs.PASS, qs.SKIPPED)
    }


def demo_inputs(**extra: list[dict[str, Any]]) -> dict:
    datasets = {"departments": [dep()], "employees": [emp()], "documents": [doc()]}
    datasets.update(extra)
    return batch(**datasets)


def demo_report(**extra: list[dict[str, Any]]) -> qs.QualityReport:
    p = params()
    result = silver(demo_inputs(**extra), DEMO)
    return evaluate(evidence(result, p), p)


# --- Rule catalogue -------------------------------------------------------------------


def test_every_silver_reason_code_belongs_to_exactly_one_group() -> None:
    reasons = {
        value
        for name, value in vars(ss).items()
        if isinstance(value, str)
        and name.isupper()
        and value == name
        and name.startswith(
            ("MISSING_PRIMARY", "MISSING_REQUIRED", "INVALID_", "NONPOSITIVE_",
             "NEGATIVE_", "EXIT_", "EXPIRY_", "INVERTED_", "CONFLICTING_",
             "DUPLICATE_")
        )
        and value not in (ss.INVALID_OWNER,)
    }  # fmt: skip
    grouped = [c for codes in qs.QUARANTINE_GROUPS.values() for c in codes]
    assert len(grouped) == len(set(grouped))
    assert set(grouped) == reasons
    assert set(ss.INVALID_REASON.values()) <= set(grouped)


def test_rules_have_a_severity_and_only_section_19_thresholds() -> None:
    for rule in qs.RULES.values():
        assert rule.severity in (qs.BLOCKING, qs.WARNING)
    thresholds = {
        c: r.threshold for c, r in qs.RULES.items() if r.threshold is not None
    }
    assert thresholds == {"REJECTION_THRESHOLD": 0.05, "OWNER_COMPLETENESS": 0.98}
    assert qs.RULES["REJECTION_THRESHOLD"].severity == qs.BLOCKING
    assert qs.RULES["OWNER_COMPLETENESS"].severity == qs.WARNING


def test_dataset_rules_follow_the_silver_contract() -> None:
    assert "BUSINESS_KEY_UNIQUE" in qs.state_rules("document_versions")
    assert "BUSINESS_KEY_UNIQUE" in qs.state_rules("records")
    assert "BUSINESS_KEY_UNIQUE" not in qs.state_rules("documents")
    assert set(qs.OWNER_RULES) <= set(qs.state_rules("documents"))
    assert set(qs.VERSION_RULES) <= set(qs.state_rules("document_versions"))
    assert "ALLOWED_VALUES" not in qs.state_rules("records")  # codes, not statuses
    assert qs.allowed_columns("documents") == {
        "document_status": ss.DOCUMENT_STATUSES,
        "owner_flag": qs.OWNER_FLAGS,
    }
    for dataset in ALL:
        required = qs.required_columns(dataset)
        assert set(required) <= {n for n, _ in ss.silver_columns(dataset)}
        assert "owner_id" not in required and "expiry_date" not in required
        assert "batch_id" in required and "source_row_position" in required


def test_probe_state_makes_every_state_rule_fail_somewhere() -> None:
    """The Databricks parity check is only as good as the probe's coverage."""
    tables, quarantine = qs.probe_state()
    facts = qs.measure_state(tables, quarantine, ss.PROBE_BATCH)
    failing = {rule for (_, rule), m in facts.measures.items() if m.failed}
    every = {rule for d in ALL for rule in qs.state_rules(d)}
    assert every - failing == set()
    groups = {g for f in facts.quarantine.values() for g, n, _ in f.groups if n}
    assert groups == set(qs.QUARANTINE_GROUPS)
    assert any(f.incomplete for f in facts.quarantine.values())
    assert set(facts.rows) == set(ALL)


# --- Fixtures through the real chain --------------------------------------------------


@pytest.fixture(scope="module")
def demo_silver(demo_dir: Path, tmp_path_factory: pytest.TempPathFactory):
    from tests.unit.ingestion_support import SETTINGS

    batch_dir = extract_batch(
        ExtractionRequest(
            profile="demo",
            output_dir=tmp_path_factory.mktemp("quality-demo"),
            source_dir=demo_dir.parent,
            batch_id="demo-batch",
        ),
        mysql_settings=SETTINGS,
        mysql_connect=FakeConnector(tables_from_fixture(demo_dir / "clean")),
        clock=lambda: AS_OF,
    ).batch_dir
    inputs = bronze_inputs(batch_dir, DEMO)
    return inputs, silver(inputs, DEMO)


def _full(small_dir: Path, tmp: pytest.TempPathFactory, variant: str):
    records = small_dir / variant / "rms" / "records.jsonl"
    with api_client(records, "small", variant) as client:
        batch_dir = extract_batch(
            ExtractionRequest(
                profile="small",
                variant=variant,
                output_dir=tmp.mktemp(f"quality-{variant}"),
                source_dir=small_dir.parent,
                batch_id=f"full-{variant}",
            ),
            mysql_settings=SMALL_SETTINGS,
            mysql_connect=FakeConnector(tables_from_fixture(small_dir / variant)),
            records_client=client,
            clock=lambda: AS_OF,
        ).batch_dir
    inputs = bronze_inputs(batch_dir, ALL)
    return inputs, silver(inputs, ALL)


@pytest.fixture(scope="module")
def faulty_silver(small_dir: Path, tmp_path_factory: pytest.TempPathFactory):
    return _full(small_dir, tmp_path_factory, "faulty")


@pytest.fixture(scope="module")
def clean_silver(small_dir: Path, tmp_path_factory: pytest.TempPathFactory):
    return _full(small_dir, tmp_path_factory, "clean")


def test_valid_demo_fixture_passes_with_ownership_warnings(demo_silver) -> None:
    _, result = demo_silver
    p = params("demo", "demo-batch")
    report = evaluate(evidence(result, p), p)
    assert report.passed
    assert report.silver_run_id == SILVER_RUN
    # Section 9: DOC001 resigned owner, DOC003 no owner; both stay in Silver.
    assert outcome(report, "documents", "OWNER_INACTIVE")["sample_keys"] == ["DOC001"]
    assert outcome(report, "documents", "OWNER_MISSING")["sample_keys"] == ["DOC003"]
    completeness = outcome(report, "documents", "OWNER_COMPLETENESS")
    assert (completeness["status"], completeness["measured_value"]) == (qs.WARN, 0.75)
    assert not_passing(report) == {
        ("documents", "OWNER_INACTIVE"): qs.WARN,
        ("documents", "OWNER_MISSING"): qs.WARN,
        ("documents", "OWNER_COMPLETENESS"): qs.WARN,
    }
    # Versions, RMS and WMS are not part of the demo: every rule SKIPPED.
    for dataset in set(ALL) - set(DEMO):
        rows = [r for r in report.rows if r["dataset"] == dataset]
        assert len(rows) == len(qs.dataset_rules(dataset))
        assert {r["status"] for r in rows} == {qs.SKIPPED}
        assert all(r["evaluated"] is None for r in rows)


def test_valid_full_fixture_passes_without_findings(clean_silver) -> None:
    _, result = clean_silver
    p = params("small", "full-clean")
    report = evaluate(evidence(result, p, "clean"), p)
    assert report.passed
    assert not_passing(report) == {}
    for dataset in ALL:
        assert outcome(report, dataset, "ROW_ACCOUNTING")["failed"] == 0
        assert outcome(report, dataset, "REJECTION_THRESHOLD")["failed"] == 0
    assert outcome(report, "records", "REFERENTIAL_INTEGRITY")["status"] == qs.SKIPPED


def test_faulty_full_fixture_detects_the_known_faults(
    faulty_silver, small_expected_errors: dict[str, Any]
) -> None:
    _, result = faulty_silver
    p = params("small", "full-faulty")
    report = evaluate(evidence(result, p, "faulty"), p)
    faults = {
        f["expected_rule"]: f
        for f in small_expected_errors["faults"]
        if f["variant"] == "faulty"
    }
    assert report.passed  # every fault is within the gates; counts balance
    assert not_passing(report) == {
        ("documents", "OWNER_INACTIVE"): qs.WARN,
        ("documents", "OWNER_MISSING"): qs.WARN,
        ("document_versions", "VERSION_GAPS"): qs.WARN,
        ("records", "REJECTED_INVALID_DATES"): qs.WARN,
        ("document_activities", "DUPLICATES_COLLAPSED"): qs.WARN,
    }
    assert outcome(report, "documents", "OWNER_INACTIVE")["sample_keys"] == [
        faults["INACTIVE_OWNER"]["document_id"]
    ]
    assert outcome(report, "documents", "OWNER_MISSING")["sample_keys"] == [
        faults["MISSING_OWNER"]["document_id"]
    ]
    gap = outcome(report, "document_versions", "VERSION_GAPS")
    gap_rows = [
        v["version_id"]
        for v in result.tables["document_versions"]
        if v["document_id"] == faults["VERSION_GAP"]["document_id"]
        and v["version_number"] == 3
    ]
    assert gap["sample_keys"] == gap_rows and gap["failed"] == 1
    dates = outcome(report, "records", "REJECTED_INVALID_DATES")
    assert (dates["evaluated"], dates["failed"]) == (1000, 1)
    assert dates["sample_keys"] == [faults["INVALID_DATE"]["affected_id"]]
    threshold = outcome(report, "records", "REJECTION_THRESHOLD")
    assert (threshold["status"], threshold["measured_value"]) == (qs.PASS, 0.001)
    assert outcome(report, "records", "QUARANTINE_ACCOUNTING")["status"] == qs.PASS
    duplicates = outcome(report, "document_activities", "DUPLICATES_COLLAPSED")
    assert (duplicates["evaluated"], duplicates["failed"]) == (5001, 1)
    completeness = outcome(report, "documents", "OWNER_COMPLETENESS")
    assert (completeness["status"], completeness["measured_value"]) == (qs.PASS, 0.999)
    for dataset in ALL:
        assert outcome(report, dataset, "ROW_ACCOUNTING")["status"] == qs.PASS
    # Reconciliation faults are T9: the orphan record is not judged here.
    assert outcome(report, "records", "REFERENTIAL_INTEGRITY")["status"] == qs.SKIPPED


def test_faulty_full_replay_gives_the_same_outcomes(faulty_silver) -> None:
    inputs, first = faulty_silver
    p = params("small", "full-faulty")
    replay = silver(inputs, ALL, first, run_id=SILVER_REPLAY)
    events = silver_events(first, p, "faulty") + silver_events(
        replay, p, "faulty", SILVER_REPLAY, EVENT_UTC + timedelta(hours=1)
    )
    before = evaluate(evidence(first, p, "faulty"), p)
    after = evaluate(evidence(replay, p, "faulty", events), p)
    assert after.silver_run_id == SILVER_REPLAY

    def shape(report):
        keep = ("dataset", "rule_code", "status", "evaluated", "failed", "sample_keys")
        return [{k: r[k] for k in keep} for r in report.rows]

    assert shape(after) == shape(before)


# --- Single rules ---------------------------------------------------------------------


def _edited(result: ss.SilverResult, edit) -> ss.SilverResult:
    changed = copy.deepcopy(result)
    edit(changed.tables)
    return changed


def _demo_state(edit) -> qs.QualityReport:
    """A valid demo-mode state, edited after Silver as a regression would."""
    p = params()
    result = silver(demo_inputs(), DEMO)
    ev = evidence(result, p)
    edited = _edited(result, edit)
    ev.state = qs.measure_state(edited.tables, edited.quarantine, p.batch_id)
    return evaluate(ev, p)


def test_missing_required_field_blocks() -> None:
    def edit(tables):
        tables["employees"][0]["designation"] = None

    report = _demo_state(edit)
    row = outcome(report, "employees", "REQUIRED_FIELDS")
    assert (row["status"], row["failed"], row["sample_keys"]) == (qs.FAIL, 1, ["E1"])
    assert not report.passed
    assert "employees.REQUIRED_FIELDS" in report.gate["detail"]


def test_duplicate_primary_key_blocks_and_updates_state_row_count() -> None:
    def edit(tables):
        tables["documents"].append(dict(tables["documents"][0]))

    report = _demo_state(edit)
    assert outcome(report, "documents", "PRIMARY_KEY_UNIQUE")["failed"] == 2
    assert outcome(report, "documents", "STATE_ROW_COUNT")["status"] == qs.FAIL
    assert not report.passed


def test_null_primary_key_is_not_unique() -> None:
    def edit(tables):
        tables["departments"][0]["department_id"] = None

    report = _demo_state(edit)
    assert outcome(report, "departments", "PRIMARY_KEY_UNIQUE")["status"] == qs.FAIL
    assert outcome(report, "departments", "REQUIRED_FIELDS")["status"] == qs.FAIL


def test_duplicate_secondary_keys_block() -> None:
    p = params("small")
    inputs = batch(
        departments=[dep()],
        employees=[emp()],
        documents=[doc(), doc("DOC2")],
        document_versions=[ver("V1"), ver("V2", "DOC2")],
        records=[rec("R1"), rec("R2", "DOC2")],
        document_activities=[act()],
    )
    result = silver(inputs, ALL)

    def edit(tables):
        tables["records"][1]["document_id"] = "DOC1"
        tables["document_versions"][1]["document_id"] = "DOC1"

    edited = _edited(result, edit)
    ev = evidence(result, p)
    ev.state = qs.measure_state(edited.tables, edited.quarantine, p.batch_id)
    report = evaluate(ev, p)
    records = outcome(report, "records", "BUSINESS_KEY_UNIQUE")
    assert (records["failed"], records["sample_keys"]) == (2, ["DOC1"])
    versions = outcome(report, "document_versions", "BUSINESS_KEY_UNIQUE")
    assert versions["sample_keys"] == ["DOC1|1"]
    assert not report.passed


def test_invalid_reference_is_a_warning_not_a_failure() -> None:
    report = demo_report(employees=[emp(), emp("E2", department_id="D9")])
    row = outcome(report, "employees", "REFERENTIAL_INTEGRITY")
    assert (row["status"], row["sample_keys"]) == (qs.WARN, ["E2"])
    assert report.passed


def test_invalid_dates_are_rejected_and_counted_by_reason_group() -> None:
    report = demo_report(
        departments=[dep(), dep("D2", created_date="2026-02-30")],
    )
    dates = outcome(report, "departments", "REJECTED_INVALID_DATES")
    assert (dates["status"], dates["evaluated"], dates["failed"]) == (qs.WARN, 2, 1)
    # One of two rows is 50 %: above the 5 % limit, so the gate blocks.
    threshold = outcome(report, "departments", "REJECTION_THRESHOLD")
    assert (threshold["status"], threshold["measured_value"]) == (qs.FAIL, 0.5)
    assert outcome(report, "departments", "QUARANTINE_ACCOUNTING")["status"] == qs.PASS
    assert not report.passed


def test_out_of_range_and_unknown_values_in_silver_block() -> None:
    def edit(tables):
        tables["documents"][0]["expiry_date"] = datetime(2000, 1, 1).date()
        tables["employees"][0]["employment_status"] = "ON_LEAVE"

    report = _demo_state(edit)
    assert outcome(report, "documents", "VALID_RANGES")["status"] == qs.FAIL
    assert outcome(report, "employees", "ALLOWED_VALUES")["status"] == qs.FAIL
    assert not report.passed


def test_version_gap_is_a_warning_and_a_wrong_latest_flag_blocks() -> None:
    p = params("small")
    inputs = batch(
        departments=[dep()],
        employees=[emp()],
        documents=[doc(current_version=3)],
        document_versions=[ver("V1"), ver("V3", number=3)],
        records=[rec()],
        document_activities=[act()],
    )
    result = silver(inputs, ALL)
    report = evaluate(evidence(result, p), p)
    gap = outcome(report, "document_versions", "VERSION_GAPS")
    assert (gap["status"], gap["sample_keys"]) == (qs.WARN, ["V3"])
    assert report.passed

    def edit(tables):
        for row in tables["document_versions"]:
            row["is_latest_version"] = True

    edited = _edited(result, edit)
    ev = evidence(result, p)
    ev.state = qs.measure_state(edited.tables, edited.quarantine, p.batch_id)
    report = evaluate(ev, p)
    latest = outcome(report, "document_versions", "LATEST_VERSION_FLAG")
    assert (latest["status"], latest["sample_keys"]) == (qs.FAIL, ["V1"])


def test_missing_invalid_and_inactive_owners_are_separate_warnings() -> None:
    report = demo_report(
        employees=[
            emp(),
            emp("E2", employment_status="RESIGNED", exit_date="2026-01-01"),
        ],
        documents=[
            doc(),
            doc("DOC2", owner_id=""),
            doc("DOC3", owner_id="E9"),
            doc("DOC4", owner_id="E2"),
        ],
    )
    assert outcome(report, "documents", "OWNER_MISSING")["sample_keys"] == ["DOC2"]
    assert outcome(report, "documents", "OWNER_INVALID")["sample_keys"] == ["DOC3"]
    assert outcome(report, "documents", "OWNER_INACTIVE")["sample_keys"] == ["DOC4"]
    assert outcome(report, "documents", "OWNER_FLAG_CONSISTENCY")["status"] == qs.PASS
    completeness = outcome(report, "documents", "OWNER_COMPLETENESS")
    # Missing and unknown owners are incomplete; an inactive owner is recorded.
    assert (completeness["failed"], completeness["measured_value"]) == (2, 0.5)
    assert report.passed  # ownership exceptions never block


def test_stale_owner_flag_blocks() -> None:
    def edit(tables):
        tables["employees"][0]["employment_status"] = "TERMINATED"

    report = _demo_state(edit)
    row = outcome(report, "documents", "OWNER_FLAG_CONSISTENCY")
    assert (row["status"], row["sample_keys"]) == (qs.FAIL, ["DOC1"])


def _owner_documents(total: int, missing: int) -> qs.QualityReport:
    documents = [
        doc(f"DOC{i:03d}", owner_id="" if i < missing else "E1") for i in range(total)
    ]
    return demo_report(documents=documents)


def test_owner_completeness_at_98_percent_passes() -> None:
    row = outcome(_owner_documents(50, 1), "documents", "OWNER_COMPLETENESS")
    assert (row["status"], row["measured_value"], row["threshold"]) == (
        qs.PASS,
        0.98,
        0.98,
    )


def test_owner_completeness_below_98_percent_is_flagged_for_review() -> None:
    report = _owner_documents(50, 2)
    row = outcome(report, "documents", "OWNER_COMPLETENESS")
    assert (row["status"], row["measured_value"]) == (qs.WARN, 0.96)
    assert report.passed  # a review flag, not a blocking failure


# --- Accounting and thresholds --------------------------------------------------------


def _threshold(received: int, rejected: int) -> dict[str, Any]:
    departments = [dep(f"D{i}") for i in range(1, received - rejected + 1)]
    departments += [dep(f"X{i}", department_status="UNKNOWN") for i in range(rejected)]
    report = demo_report(departments=departments)
    return outcome(report, "departments", "REJECTION_THRESHOLD")


def test_rejection_below_five_percent_passes() -> None:
    row = _threshold(21, 1)
    assert (row["status"], row["evaluated"], row["failed"]) == (qs.PASS, 21, 1)


def test_rejection_of_exactly_five_percent_passes() -> None:
    row = _threshold(20, 1)
    assert (row["status"], row["measured_value"], row["comparison"]) == (
        qs.PASS,
        0.05,
        "<=",
    )


def test_rejection_above_five_percent_blocks() -> None:
    row = _threshold(20, 2)
    assert (row["status"], row["measured_value"]) == (qs.FAIL, 0.1)


def test_threshold_uses_exact_integer_arithmetic() -> None:
    p = params()
    result = silver(demo_inputs(), DEMO)
    cases = ((100, 5, qs.PASS), (100, 6, qs.FAIL), (1000, 50, qs.PASS))
    for received, rejected, expected in (*cases, (1000, 51, qs.FAIL)):
        ev = evidence(result, p)
        for event in ev.silver_events:
            if event["dataset"] == "documents":
                event.update(received=received, rejected=rejected,
                             accepted=received - rejected)  # fmt: skip
        row = outcome(evaluate(ev, p), "documents", "REJECTION_THRESHOLD")
        assert row["status"] == expected, (received, rejected)


def test_correct_row_accounting_passes() -> None:
    report = demo_report()
    for dataset in DEMO:
        row = outcome(report, dataset, "ROW_ACCOUNTING")
        assert (row["status"], row["failed"]) == (qs.PASS, 0)
        assert outcome(report, dataset, "SOURCE_COUNT_MATCH")["status"] == qs.PASS
        assert outcome(report, dataset, "STATE_ROW_COUNT")["status"] == qs.PASS


def test_incorrect_row_accounting_blocks() -> None:
    p = params()
    result = silver(demo_inputs(), DEMO)
    ev = evidence(result, p)
    for event in ev.silver_events:
        if event["dataset"] == "employees":
            event["accepted"] += 1
    report = evaluate(ev, p)
    row = outcome(report, "employees", "ROW_ACCOUNTING")
    assert (row["status"], row["failed"]) == (qs.FAIL, 1)
    assert not report.passed


def test_source_count_difference_blocks() -> None:
    p = params()
    result = silver(demo_inputs(), DEMO)
    ev = evidence(result, p)
    ev.bronze_rows["documents"] = 2
    report = evaluate(ev, p)
    row = outcome(report, "documents", "SOURCE_COUNT_MATCH")
    assert (row["status"], row["failed"]) == (qs.FAIL, 1)
    assert "bronze rows 2" in row["detail"]


def test_quarantine_accounting_requires_every_rejected_row() -> None:
    p = params()
    result = silver(demo_inputs(departments=[dep(), dep("D2", created_date="x")]), DEMO)
    assert len(result.quarantine) == 1
    ev = evidence(result, p)
    assert outcome(evaluate(ev, p), "departments", "QUARANTINE_ACCOUNTING")[
        "status"
    ] == (qs.PASS)
    ev.state = qs.measure_state(result.tables, [], p.batch_id)
    row = outcome(evaluate(ev, p), "departments", "QUARANTINE_ACCOUNTING")
    assert (row["status"], row["failed"]) == (qs.FAIL, 1)


def test_quarantine_rows_need_known_reasons_and_a_payload() -> None:
    p = params()
    result = silver(demo_inputs(departments=[dep(), dep("D2", created_date="x")]), DEMO)
    broken = [dict(result.quarantine[0], original_payload="", reason_codes=["X"])]
    ev = evidence(result, p)
    ev.state = qs.measure_state(result.tables, broken, p.batch_id)
    row = outcome(evaluate(ev, p), "departments", "QUARANTINE_ACCOUNTING")
    assert (row["status"], row["failed"]) == (qs.FAIL, 1)


def test_quarantine_of_another_batch_is_not_counted() -> None:
    p = params()
    result = silver(demo_inputs(departments=[dep(), dep("D2", created_date="x")]), DEMO)
    other = [dict(q, batch_id="other") for q in result.quarantine]
    ev = evidence(result, p)
    ev.state = qs.measure_state(result.tables, result.quarantine + other, p.batch_id)
    row = outcome(evaluate(ev, p), "departments", "QUARANTINE_ACCOUNTING")
    assert (row["status"], row["evaluated"]) == (qs.PASS, 1)


def _empty_documents(**kw: Any) -> qs.QualityReport:
    p = params()
    result = silver(demo_inputs(documents=[]), DEMO)
    return evaluate(evidence(result, p), p, **kw)


def test_empty_required_full_snapshot_blocks() -> None:
    report = _empty_documents()
    row = outcome(report, "documents", "EMPTY_SNAPSHOT")
    assert (row["status"], row["evaluated"]) == (qs.FAIL, 0)
    assert "empty full snapshot" in row["detail"]
    assert outcome(report, "documents", "REJECTION_THRESHOLD")["status"] == qs.SKIPPED
    assert outcome(report, "documents", "OWNER_COMPLETENESS")["status"] == (
        qs.NOT_EVALUATED
    )
    assert not report.passed


def test_zero_change_incremental_feed_is_valid() -> None:
    report = _empty_documents(load_types={"documents": qs.INCREMENTAL})
    row = outcome(report, "documents", "EMPTY_SNAPSHOT")
    assert (row["status"], row["detail"]) == (qs.PASS, "zero-change incremental feed")
    assert outcome(report, "documents", "ROW_ACCOUNTING")["status"] == qs.PASS
    assert outcome(report, "documents", "REJECTION_THRESHOLD")["status"] == qs.SKIPPED
    assert report.passed  # the OWNER_COMPLETENESS NOT_EVALUATED is a warning rule


def test_current_deliveries_are_full_snapshots() -> None:
    assert qs.CURRENT_LOAD_TYPE == qs.FULL_SNAPSHOT


# --- Warning versus blocking ----------------------------------------------------------


def test_warnings_never_block_and_blocking_failures_always_do() -> None:
    report = demo_report(documents=[doc(), doc("DOC2", owner_id="")])
    assert report.warnings() and report.passed
    assert report.gate["detail"].endswith("warning(s) for review")
    for row in report.rows:
        if row["status"] == qs.WARN:
            assert row["severity"] == qs.WARNING
        if row["status"] == qs.FAIL:
            assert row["severity"] == qs.BLOCKING

    def edit(tables):
        tables["documents"][0]["owner_flag"] = None

    failed = _demo_state(edit)
    assert not failed.passed
    assert failed.gate["status"] == qs.FAIL
    assert failed.gate["failed"] == len(failed.blocking_failures())


# --- Missing evidence, isolation and failure handling ---------------------------------


def _missing_report(mutate) -> qs.QualityReport:
    p = params()
    result = silver(demo_inputs(), DEMO)
    ev = evidence(result, p)
    mutate(ev, result, p)
    return evaluate(ev, p)


def test_no_silver_run_blocks_and_nothing_is_read_as_success() -> None:
    def mutate(ev, result, p):
        ev.silver_events = []

    report = _missing_report(mutate)
    assert outcome(report, qs.ALL, "SILVER_RUN_EVIDENCE")["status"] == qs.FAIL
    assert report.silver_run_id is None
    for dataset in DEMO:
        assert outcome(report, dataset, "UPSTREAM_EVIDENCE")["status"] == qs.FAIL
        for rule in ("ROW_ACCOUNTING", "REJECTION_THRESHOLD", "QUARANTINE_ACCOUNTING"):
            assert outcome(report, dataset, rule)["status"] == qs.NOT_EVALUATED
    assert statuses(report)[qs.PASS] > 0  # state rules still measured
    assert not report.passed


def test_missing_bronze_delivery_blocks() -> None:
    def mutate(ev, result, p):
        ev.deliveries = [d for d in ev.deliveries if d["dataset"] != "employees"]
        ev.bronze_rows["employees"] = None

    report = _missing_report(mutate)
    row = outcome(report, "employees", "UPSTREAM_EVIDENCE")
    assert row["status"] == qs.FAIL and "run 01_bronze" in row["detail"]
    assert outcome(report, "employees", "SOURCE_COUNT_MATCH")["status"] == (
        qs.NOT_EVALUATED
    )
    assert not report.passed


@pytest.mark.parametrize(
    ("final", "expected"),
    [(ss.FAILED, "FAILED"), (None, "no COMPLETED event")],
)
def test_failed_or_unfinished_silver_run_blocks(final, expected) -> None:
    def mutate(ev, result, p):
        ev.silver_events = silver_events(result, p, "clean", final=final)

    report = _missing_report(mutate)
    row = outcome(report, qs.ALL, "SILVER_RUN_EVIDENCE")
    assert row["status"] == qs.FAIL and expected in row["detail"]
    assert not report.passed


def test_only_the_latest_silver_run_is_counted() -> None:
    """Earlier attempts of the batch are kept in the log but never summed."""
    p = params()
    inputs = demo_inputs()
    first = silver(inputs, DEMO)
    replay = silver(inputs, DEMO, first, run_id=SILVER_REPLAY)
    events = silver_events(first, p, "clean") + silver_events(
        replay, p, "clean", SILVER_REPLAY, EVENT_UTC + timedelta(hours=1)
    )
    report = evaluate(evidence(replay, p, events=events), p)
    assert report.passed and report.silver_run_id == SILVER_REPLAY
    accounting = outcome(report, "documents", "ROW_ACCOUNTING")
    assert accounting["evaluated"] == 1  # not 2
    assert (
        "inserted 0 + updated 0 + unchanged 1"
        in outcome(report, "documents", "STATE_ROW_COUNT")["detail"]
    )


def test_state_of_a_later_batch_is_not_judged_as_this_batch() -> None:
    p = params(batch_id="b1")
    result = silver(demo_inputs(), DEMO)
    later = silver_events(
        result, params(batch_id="b2"), "clean", SILVER_REPLAY, EVENT_UTC + timedelta(1)
    )
    report = evaluate(
        evidence(result, p, events=silver_events(result, p, "clean") + later), p
    )
    row = outcome(report, qs.ALL, "SILVER_RUN_EVIDENCE")
    assert row["status"] == qs.FAIL and "processed batch b2" in row["detail"]
    assert not report.passed


def test_demo_and_small_namespaces_stay_isolated() -> None:
    demo = params("demo", "demo-live-001")
    small = params("small", "small-faulty-live-001")
    assert demo.namespace != small.namespace
    assert qs.quality_table(demo) == qs.quality_table(small)  # one shared audit log
    # A small batch evaluated against the demo namespace finds no run of its own.
    result = silver(demo_inputs(), DEMO)
    demo_events = silver_events(result, demo, "clean")
    wrong = params("demo", "small-faulty-live-001")
    report = evaluate(evidence(result, wrong, events=demo_events), wrong)
    assert not report.passed
    rows = report.rows
    assert {r["silver_namespace"] for r in rows} == {demo.namespace}
    assert {r["batch_id"] for r in rows} == {"small-faulty-live-001"}


def test_schema_drift_blocks_and_marks_state_rules_not_evaluated() -> None:
    def mutate(ev, result, p):
        ev.schema_problems["documents"] = ["missing columns: owner_flag"]
        tables = {d: rows for d, rows in result.tables.items() if d != "documents"}
        ev.state = qs.measure_state(tables, result.quarantine, p.batch_id)

    report = _missing_report(mutate)
    assert outcome(report, "documents", "SCHEMA_CONTRACT")["status"] == qs.FAIL
    for rule in qs.state_rules("documents"):
        assert outcome(report, "documents", rule)["status"] == qs.NOT_EVALUATED
    assert outcome(report, "documents", "STATE_ROW_COUNT")["status"] == (
        qs.NOT_EVALUATED
    )
    # employees still measured; departments -> employees references still known.
    assert outcome(report, "employees", "REQUIRED_FIELDS")["status"] == qs.PASS
    assert not report.passed


def test_missing_quarantine_table_is_not_read_as_no_rejections() -> None:
    def mutate(ev, result, p):
        ev.schema_problems[ss.QUARANTINE_TABLE] = [ss.MISSING_TABLE]
        ev.state = qs.measure_state(result.tables, None, p.batch_id)

    report = _missing_report(mutate)
    row = outcome(report, "documents", "QUARANTINE_ACCOUNTING")
    assert row["status"] == qs.NOT_EVALUATED
    assert not report.passed


# --- Audit rows -----------------------------------------------------------------------


def test_result_rows_match_the_audit_table_and_identify_the_attempt() -> None:
    p = params("demo", "demo-live-001")
    result = silver(demo_inputs(), DEMO)
    report = evaluate(evidence(result, p), p)
    names = [n for n, _ in qs.QUALITY_COLUMNS]
    keys = Counter(tuple(r[k] for k in qs.QUALITY_KEY) for r in report.rows)
    assert max(keys.values()) == 1
    for row in report.rows:
        assert list(row) == names or set(row) == set(names)
        assert row["run_id"] == QUALITY_RUN
        assert row["silver_run_id"] == SILVER_RUN
        assert (row["batch_id"], row["profile"], row["variant"], row["mode"]) == (
            "demo-live-001",
            "demo",
            "clean",
            "demo",
        )
        assert row["status"] in qs.STATUSES
        assert row["evaluated_utc"] == QUALITY_UTC
        assert str(row["reporting_date"]) == "2026-12-30"
    expected_rows = 2 + sum(len(qs.dataset_rules(d)) for d in ALL)
    assert len(report.rows) == expected_rows


def test_quality_replay_is_deterministic_apart_from_the_attempt() -> None:
    result = silver(demo_inputs(), DEMO)
    first = evaluate(evidence(result, params()), params())
    again = evaluate(
        evidence(result, params(run_id=QUALITY_REPLAY)), params(run_id=QUALITY_REPLAY)
    )
    strip = lambda rows: [{k: v for k, v in r.items() if k != "run_id"} for r in rows]  # noqa: E731
    assert strip(again.rows) == strip(first.rows)
    assert {r["run_id"] for r in again.rows} == {QUALITY_REPLAY}


# --- Preflight ------------------------------------------------------------------------


class FakeStore:
    def __init__(self, tables=None, deliveries=None, runs=None) -> None:
        self.tables = tables or {}
        self.deliveries = deliveries or []
        self.runs = runs or set()

    def table_problems(self, name: str, expected) -> list[str]:
        if name not in self.tables:
            return [ss.MISSING_TABLE]
        return bs.column_problems(self.tables[name], expected)

    def saved_deliveries(self, batch_id: str) -> list[dict[str, Any]]:
        return [d for d in self.deliveries if d["batch_id"] == batch_id]

    def quality_run_ids(self) -> set[str]:
        return self.runs


def preflight(raw_overrides=None, store=None, namespace_ok=True):
    raw = {
        "catalog": "workspace",
        "schema_mapping": DEMO_MAPPING,
        "profile": "demo",
        "batch_id": "b1",
        "reporting_date": "2026-12-30",
        "table_prefix": "",
        "run_id": "",
        **(raw_overrides or {}),
    }
    checks = [bs.Check("schema.silver", qs.PASS if namespace_ok else qs.FAIL, "x")]
    return qs.run_preflight(
        raw,
        spark_available=True,
        new_run_id=lambda: QUALITY_RUN,
        namespace_checks=lambda _: checks,
        store_factory=lambda _: store or FakeStore(),
    )


def test_preflight_passes_with_missing_evidence_recorded_later() -> None:
    parsed, report = preflight()
    assert report.ok and report.new_table
    assert parsed.run_id == QUALITY_RUN
    assert any("missing evidence" in c.detail for c in report.checks)


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"batch_id": "../x"}, "batch_id"),
        ({"schema_mapping": '{"bronze": "b", "audit": "a"}'}, "schema_mapping.silver"),
        ({"run_id": "XYZ"}, "run_id"),
        ({"reporting_date": "30-12-2026"}, "reporting_date"),
    ],
)
def test_preflight_refuses_invalid_widgets(overrides, message) -> None:
    parsed, report = preflight(overrides)
    assert parsed is None and not report.ok
    assert any(message in c.detail for c in report.failures())


def test_preflight_refuses_a_missing_schema() -> None:
    _, report = preflight(namespace_ok=False)
    assert not report.ok


def test_preflight_refuses_an_incompatible_quality_table() -> None:
    p = params()
    store = FakeStore(tables={qs.quality_table(p): [("run_id", "string")]})
    _, report = preflight(store=store)
    assert [c.name for c in report.failures()] == ["audit.quality_table"]


def test_preflight_refuses_a_reused_run_id() -> None:
    p = params()
    store = FakeStore(
        tables={qs.quality_table(p): list(qs.QUALITY_COLUMNS)}, runs={QUALITY_RUN}
    )
    _, report = preflight({"run_id": QUALITY_RUN}, store=store)
    assert [c.name for c in report.failures()] == ["quality.run_id"]


def test_preflight_refuses_a_batch_of_another_profile() -> None:
    result = silver(demo_inputs(), DEMO)
    deliveries = delivery_events(result, "b1", "small", "faulty")
    _, report = preflight(store=FakeStore(deliveries=deliveries))
    (failure,) = report.failures()
    assert failure.name == "bronze.batch_identity"
    assert "profile small" in failure.detail


def test_preflight_refuses_incompatible_evidence_tables() -> None:
    p = params()
    store = FakeStore(tables={p.run_table: [("run_id", "string")]})
    _, report = preflight(store=store)
    assert [(c.name, c.dataset) for c in report.failures()] == [
        ("audit.evidence", ss.RUN_TABLE)
    ]


def test_repeated_employee_ids_do_not_break_owner_measurement() -> None:
    """A repeated key is blocked by PRIMARY_KEY_UNIQUE; the other owner rules
    still count each document once, as the Spark engine does."""

    def edit(tables):
        tables["employees"].append(dict(tables["employees"][0], employment_status=None))
        tables["employees"].append(
            dict(tables["employees"][0], employment_status="RESIGNED")
        )

    report = _demo_state(edit)
    assert outcome(report, "employees", "PRIMARY_KEY_UNIQUE")["failed"] == 3
    consistency = outcome(report, "documents", "OWNER_FLAG_CONSISTENCY")
    assert consistency["evaluated"] == 1  # documents are not multiplied
    assert not report.passed


def test_rejected_rows_without_an_id_are_sampled_by_position() -> None:
    report = demo_report(departments=[dep(), dep("")])
    row = outcome(report, "departments", "REJECTED_MISSING_VALUES")
    assert row["failed"] == 1 and row["sample_keys"][0].startswith("row ")
