"""The T9 write path (``reconcile_spark.py``) against a pyspark stand-in, no Spark.

T8 failed live with ``KeyError: 'double'`` because a table was created with a
type map that did not cover one of its columns. These tests import the real
``reconcile_spark`` module (with ``quality_spark`` and ``silver_spark``) the
way Databricks imports it, against the minimal pyspark stand-in of
``test_quality_spark_write``. The stand-in checks every value against its
column type as PySpark's ``createDataFrame`` does, and its fake session
records table creation, temp views and the insert-only ``MERGE``.

This exercises the real schema building and write code for both T9 tables:
missing tables, existing tables, NULL values, arrays, replays and history.
It is not a Spark or Delta run.
"""

from __future__ import annotations

import sys
from datetime import UTC, datetime

import pytest

from notebooks import bronze_support as bs
from notebooks import quality_support as qs
from notebooks import reconcile_support as rs
from notebooks import silver_support as ss
from tests.unit.test_quality_spark_write import (
    NOTEBOOKS,
    TOP_LEVEL,
    FakeSpark,
    _plain,
    _pyspark_modules,
)
from tests.unit.test_quality_support import QUALITY_RUN, SILVER_RUN, params

RECON_RUN, RECON_REPLAY = "c" * 32, "d" * 32
DETECTED = datetime(2027, 1, 3, 10, 0, tzinfo=UTC)
MODULES = (*TOP_LEVEL, "reconcile_support", "reconcile_spark")


@pytest.fixture
def reconcile_spark(monkeypatch: pytest.MonkeyPatch):
    """The real reconcile_spark module, imported as in Databricks (top level)."""
    for name, module in _pyspark_modules().items():
        monkeypatch.setitem(sys.modules, name, module)
    for name in MODULES:
        monkeypatch.delitem(sys.modules, name, raising=False)
    monkeypatch.syspath_prepend(str(NOTEBOOKS))
    import reconcile_spark as module  # noqa: PLC0415

    yield module
    for name in MODULES:
        sys.modules.pop(name, None)


def _report(run_id: str = RECON_RUN, blocked: bool = False):
    """A COMPLETED probe attempt with 13 findings, or a BLOCKED one."""
    tables, quarantine = rs.probe_state()
    for row in tables["document_activities"]:
        row["batch_id"] = ss.PROBE_BATCH
    p = params("small", ss.PROBE_BATCH, run_id)
    upstream = rs.Upstream(
        qs.SilverRun(None if blocked else SILVER_RUN, (), "no run" if blocked else ""),
        rs.QualityAttempt(None if blocked else QUALITY_RUN),
        {"profile": "small", "variant": "faulty", "mode": bs.FULL_MODE},
        (),
    )
    facts = None if blocked else rs.measure(tables, quarantine, ss.PROBE_BATCH)
    return p, rs.evaluate(p, upstream, facts, DETECTED)


def _rows(spark: FakeSpark, table: str) -> list[dict]:
    return spark.tables[_plain(table)]["rows"]


def _complete(module, spark: FakeSpark, p, report):
    """The notebook's write order for a COMPLETED attempt."""
    store = module.SparkReconcileStore(spark, p)
    store.ensure_tables()
    store.record([report.event(rs.STARTED, DETECTED)])
    store.write_findings(report.findings)
    store.record(report.rule_rows + [report.event(rs.COMPLETED, DETECTED)])
    return store


def test_every_column_type_is_in_the_type_map(reconcile_spark) -> None:
    for columns in (rs.RESULT_COLUMNS, rs.RUN_COLUMNS):
        assert {kind for _, kind in columns} <= set(reconcile_spark.SPARK_TYPES)
        schema = reconcile_spark.struct_type(list(columns))
        assert [(f.name, f.dataType.simpleString()) for f in schema] == list(columns)
        assert all(f.nullable for f in schema)


def test_missing_tables_are_created_as_delta_and_written(reconcile_spark) -> None:
    spark = FakeSpark()
    p, report = _report()
    store = _complete(reconcile_spark, spark, p, report)
    results, runs = _plain(rs.results_table(p)), _plain(rs.runs_table(p))
    assert spark.created == [results, runs]
    assert spark.formats == ["delta", "delta"]
    for table, columns in ((results, rs.RESULT_COLUMNS), (runs, rs.RUN_COLUMNS)):
        schema = spark.tables[table]["schema"]
        assert [(f.name, f.dataType.simpleString()) for f in schema] == list(columns)
    assert store.stored_findings() == len(report.findings) == 13
    statuses = [(r["rule_code"], r["status"]) for r in _rows(spark, runs)]
    assert statuses[0] == (rs.ALL, rs.STARTED)
    assert statuses[-1] == (rs.ALL, rs.COMPLETED)
    assert len(statuses) == 2 + len(rs.PRECONDITIONS) + len(rs.FINDING_RULES)
    assert spark.views == {}  # temp views are dropped


def test_existing_tables_are_not_recreated(reconcile_spark) -> None:
    spark = FakeSpark()
    p, report = _report()
    reconcile_spark.SparkReconcileStore(spark, p).ensure_tables()
    _complete(reconcile_spark, spark, p, report)
    assert len(spark.created) == 2
    assert len(_rows(spark, rs.results_table(p))) == 13


def test_writes_are_insert_only_and_never_duplicate(reconcile_spark) -> None:
    spark = FakeSpark()
    p, report = _report()
    store = _complete(reconcile_spark, spark, p, report)
    results = _rows(spark, rs.results_table(p))
    runs = _rows(spark, rs.runs_table(p))
    before = ([dict(r) for r in results], [dict(r) for r in runs])
    # A rerun cell with the same run_id changes nothing.
    store.write_findings([dict(r, detail="changed") for r in report.findings])
    store.record(report.rule_rows + [report.event(rs.COMPLETED, DETECTED)])
    assert (results, runs) == before
    for statement in spark.statements:
        assert "WHEN NOT MATCHED THEN INSERT *" in statement
        assert "UPDATE" not in statement and "DELETE" not in statement
    assert any(
        all(f"t.`{k}` = s.`{k}`" in s for k in rs.RESULT_KEY) for s in spark.statements
    )
    assert any(
        all(f"t.`{k}` = s.`{k}`" in s for k in rs.RUN_KEY) for s in spark.statements
    )


def test_replay_adds_a_new_attempt_and_keeps_history(reconcile_spark) -> None:
    spark = FakeSpark()
    p, report = _report()
    _complete(reconcile_spark, spark, p, report)
    first = [dict(r) for r in _rows(spark, rs.results_table(p))]
    p2, replay = _report(RECON_REPLAY)
    store = _complete(reconcile_spark, spark, p2, replay)
    rows = _rows(spark, rs.results_table(p))
    assert rows[: len(first)] == first
    assert len(rows) == 2 * len(first)
    assert store.stored_findings() == len(replay.findings)
    assert {r["run_id"] for r in rows} == {RECON_RUN, RECON_REPLAY}
    runs = _rows(spark, rs.runs_table(p))
    assert {r["run_id"] for r in runs} == {RECON_RUN, RECON_REPLAY}


def test_blocked_attempt_has_null_counts_and_no_findings(reconcile_spark) -> None:
    spark = FakeSpark()
    p, report = _report(blocked=True)
    assert report.status == rs.BLOCKED and report.findings == []
    store = reconcile_spark.SparkReconcileStore(spark, p)
    store.ensure_tables()
    store.record([report.event(rs.STARTED, DETECTED)])
    store.record(report.rule_rows + [report.event(rs.BLOCKED, DETECTED, report.detail)])
    runs = _rows(spark, rs.runs_table(p))
    assert runs[-1]["status"] == rs.BLOCKED
    assert any(r["evaluated"] is None for r in runs)
    assert store.stored_findings() == 0


def test_empty_findings_write_creates_an_empty_table(reconcile_spark) -> None:
    """A completed attempt with zero findings (the demo)."""
    spark = FakeSpark()
    p = params("demo", "demo-live-001", RECON_RUN)
    store = reconcile_spark.SparkReconcileStore(spark, p)
    store.ensure_tables()
    store.write_findings([])
    assert store.stored_findings() == 0
    assert _plain(rs.results_table(p)) in spark.tables


def test_values_fit_the_schema_exactly(reconcile_spark) -> None:
    _, report = _report()
    ints = {n for n, k in rs.RESULT_COLUMNS if k == "int"}
    for row in report.findings:
        for name in ints:
            assert row[name] is None or type(row[name]) is int
        for name in rs.ARRAY_FIELDS:
            assert isinstance(row[name], list)
    for row in report.rule_rows:
        for name in ("evaluated", "issues"):
            assert row[name] is None or type(row[name]) is int
    # The stand-in refuses what PySpark refuses, so the checks above matter.
    schema = reconcile_spark.struct_type([("dms_current_version", "int")])
    with pytest.raises(TypeError, match="can not accept"):
        FakeSpark().createDataFrame([("3",)], schema)
