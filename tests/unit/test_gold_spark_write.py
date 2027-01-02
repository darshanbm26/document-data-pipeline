"""The T10 write path (``gold_spark.py``) against a pyspark stand-in, no Spark.

T8 failed live with ``KeyError: 'double'`` because a table was created with a
type map that did not cover one of its columns. These tests import the real
``gold_spark`` module (with the T7 to T9 Spark modules) the way Databricks
imports it, against the pyspark stand-in of ``test_quality_spark_write``.
The stand-in checks every value against its column type as PySpark's
``createDataFrame`` does, and the fake session below also models the three
Gold ``MERGE`` forms (update only changed rows, delete vanished groups of one
reporting date, insert only) and Delta's MERGE metrics.

Every table is written from rows built by the reference engine, so each
column of each Gold table passes through the real schema and write code:
table creation, existing tables, NULLs, dates, timestamps, integers and
doubles, first runs, replays, several reporting dates and run history. It is
not a Spark or Delta run.
"""

from __future__ import annotations

import dataclasses
import re
import sys
from datetime import date
from typing import Any

import pytest

from notebooks import gold_support as gs
from tests.unit.test_gold_support import gparams
from tests.unit.test_quality_spark_write import (
    NOTEBOOKS,
    TOP_LEVEL,
    FakeFrame,
    FakeSpark,
    _plain,
    _pyspark_modules,
)

RUN_A, RUN_B, RUN_C = "7" * 32, "8" * 32, "9" * 32
MODULES = (*TOP_LEVEL, "reconcile_support", "reconcile_spark", "gold_support",
           "gold_spark")  # fmt: skip


@pytest.fixture
def gold_spark(monkeypatch: pytest.MonkeyPatch):
    """The real gold_spark module, imported as in Databricks (top level)."""
    for name, module in _pyspark_modules().items():
        monkeypatch.setitem(sys.modules, name, module)
    for name in MODULES:
        monkeypatch.delitem(sys.modules, name, raising=False)
    monkeypatch.syspath_prepend(str(NOTEBOOKS))
    import gold_spark as module  # noqa: PLC0415

    yield module
    for name in MODULES:
        sys.modules.pop(name, None)


# --- A fake session for the Gold statements ------------------------------------------


class Row(dict):
    def asDict(self) -> dict:  # noqa: N802 - PySpark's spelling
        return dict(self)


def _predicate(text: str):
    """The SQL conditions SparkGoldStore uses on stored tables."""
    if m := re.fullmatch(r"`(\w+)` = DATE'([\d-]+)'", text):
        name, day = m.group(1), date.fromisoformat(m.group(2))
        return lambda r: r[name] == day
    if m := re.fullmatch(r"`(\w+)` BETWEEN DATE'([\d-]+)' AND DATE'([\d-]+)'", text):
        name = m.group(1)
        first, last = (date.fromisoformat(m.group(i)) for i in (2, 3))
        return lambda r: first <= r[name] <= last
    if text == "count > 1":
        return lambda r: r["count"] > 1
    raise AssertionError(f"unexpected condition: {text}")


class GoldFrame(FakeFrame):
    def where(self, predicate) -> GoldFrame:
        test = _predicate(predicate) if isinstance(predicate, str) else predicate
        return GoldFrame(self.spark, [r for r in self.rows if test(r)], self.schema)

    def groupBy(self, *names: str):  # noqa: N802
        frame = self

        class Grouped:
            def count(self) -> GoldFrame:
                counts: dict[tuple, int] = {}
                for r in frame.rows:
                    key = tuple(r[n] for n in names)
                    counts[key] = counts.get(key, 0) + 1
                rows = [dict(zip(names, k, strict=True), count=n)
                        for k, n in counts.items()]  # fmt: skip
                return GoldFrame(frame.spark, rows, frame.schema)

        return Grouped()

    def first(self):
        return Row(self.rows[0]) if self.rows else None


MERGE = re.compile(
    r"MERGE INTO (?P<table>\S+) AS t USING `(?P<view>\w+)` AS s ON (?P<on>.+?) "
    r"(?:WHEN MATCHED AND \((?P<changed>.+?)\) THEN UPDATE SET (?P<set>.+?) )?"
    r"WHEN NOT MATCHED THEN INSERT \*"
    r"(?: WHEN NOT MATCHED BY SOURCE AND t\.`reporting_date` = DATE'(?P<day>[\d-]+)'"
    r" THEN DELETE)?"
)


class GoldSpark(FakeSpark):
    """FakeSpark plus the Gold MERGE forms and Delta's MERGE metrics."""

    def createDataFrame(self, data, schema) -> GoldFrame:  # noqa: N802
        frame = super().createDataFrame(data, schema)
        return GoldFrame(self, frame.rows, frame.schema)

    def table(self, name: str) -> GoldFrame:
        entry = self.tables[_plain(name)]
        return GoldFrame(self, entry["rows"], entry["schema"])

    def sql(self, text: str) -> GoldFrame:
        self.statements.append(text)
        m = MERGE.fullmatch(text)
        assert m, f"unexpected statement: {text}"
        table = self.tables[_plain(m.group("table"))]
        source = self.views[m.group("view")]
        assert [f.name for f in source.schema] == [f.name for f in table["schema"]]
        keys = re.findall(r"t\.`(\w+)` (?:<=>|=) s\.`\1`", m.group("on"))
        compared = re.findall(
            r"NOT \(t\.`(\w+)` <=> s\.`\1`\)", m.group("changed") or ""
        )
        updated = re.findall(r"t\.`(\w+)` = s\.`\1`", m.group("set") or "")
        stored = {tuple(r[k] for k in keys): r for r in table["rows"]}
        incoming = {tuple(r[k] for k in keys) for r in source.rows}
        counts = {"num_inserted_rows": 0, "num_updated_rows": 0, "num_deleted_rows": 0}
        for row in source.rows:
            target = stored.get(tuple(row[k] for k in keys))
            if target is None:
                table["rows"].append(dict(row))
                counts["num_inserted_rows"] += 1
            elif updated and any(target[c] != row[c] for c in compared):
                target.update({c: row[c] for c in updated})
                counts["num_updated_rows"] += 1
        if m.group("day"):
            day = date.fromisoformat(m.group("day"))
            keep = [r for r in table["rows"] if r["reporting_date"] != day
                    or tuple(r[k] for k in keys) in incoming]  # fmt: skip
            counts["num_deleted_rows"] = len(table["rows"]) - len(keep)
            table["rows"][:] = keep
        counts["num_affected_rows"] = sum(counts.values())
        return GoldFrame(self, [counts], source.schema)


# --- Building models like the notebook -----------------------------------------------


def probe(run_id: str = RUN_A, day: date = gs.PROBE_DATE):
    """(parameters, model) of the engine probe: every Gold case, every type.

    The probe has NULL departments, NULL means (doubles), unknown references,
    every expiry bucket and every workflow status, so each column of each
    table is written with real values and NULLs.
    """
    tables, findings, ctx = gs.probe_state()
    ctx = dataclasses.replace(ctx, run_id=run_id, reporting_date=day)
    return gparams("small", "b1", run_id, day), gs.build(tables, findings, ctx)


def write_all(module, spark: GoldSpark, gp, model) -> dict[str, tuple]:
    """The notebook's per-table write and stored check; (inserted, updated, deleted)."""
    store = module.SparkGoldStore(spark, gp)
    written = tuple(t for t in gs.TABLES if t in model.frames)
    store.ensure_tables(written)
    result = {}
    for table in written:
        counts = store.write(table, model.frames[table])
        expected = model.metrics[f"rows.{table}"]
        assert store.stored_problems(table, expected, model.bounds) == [], table
        result[table] = (counts["inserted"], counts["updated"], counts["deleted"])
    return result


def stored(spark: GoldSpark, gp, table: str) -> list[dict[str, Any]]:
    return spark.tables[_plain(gp.gold_table(table))]["rows"]


def snapshot(spark: GoldSpark, gp) -> dict[str, list[dict[str, Any]]]:
    return {t: [dict(r) for r in stored(spark, gp, t)] for t in gs.TABLES}


def completed_report():
    """A COMPLETED report (run log rows) from the T7 -> T8 -> T9 chain."""
    from tests.unit.test_gold_support import case, full, run

    report, model = run(case(full()))
    assert report.status == gs.COMPLETED, report.blocking()
    return report, model


# --- Tests ----------------------------------------------------------------------------


def test_every_column_type_is_in_the_type_map(gold_spark) -> None:
    for columns in [t.columns for t in gs.TABLES.values()] + [gs.RUN_COLUMNS]:
        assert {kind for _, kind in columns} <= set(gold_spark.SPARK_TYPES)
        schema = gold_spark.struct_type(list(columns))
        assert [(f.name, f.dataType.simpleString()) for f in schema] == list(columns)
    kinds = {kind for t in gs.TABLES.values() for _, kind in t.columns}
    assert {"double", "date", "timestamp", "int", "bigint", "boolean"} <= kinds


def test_first_run_creates_and_fills_every_table(gold_spark) -> None:
    spark = GoldSpark()
    gp, model = probe()
    changes = write_all(gold_spark, spark, gp, model)
    expected = [_plain(gp.gold_table(t)) for t in gs.TABLES] + [_plain(gp.runs_table)]
    assert spark.created == expected
    assert set(spark.formats) == {"delta"}
    for table, spec in gs.TABLES.items():
        schema = spark.tables[_plain(gp.gold_table(table))]["schema"]
        assert [(f.name, f.dataType.simpleString()) for f in schema] == list(
            spec.columns
        )
        rows = model.metrics[f"rows.{table}"]
        assert len(stored(spark, gp, table)) == rows > 0
        assert changes[table] == (rows, 0, 0)
    assert spark.views == {}  # every temporary view is dropped
    # NULL doubles and the NULL-department group are stored as they are.
    summary = stored(spark, gp, "workflow_summary")
    assert any(r["department_id"] is None for r in summary)
    assert any(r["mean_approval_seconds"] is None for r in summary)
    assert any(type(r["mean_approval_seconds"]) is float for r in summary)


def test_existing_tables_are_not_recreated(gold_spark) -> None:
    spark = GoldSpark()
    gp, model = probe()
    write_all(gold_spark, spark, gp, model)
    created = list(spark.created)
    gold_spark.SparkGoldStore(spark, gp).ensure_tables(tuple(gs.TABLES))
    assert spark.created == created  # saveAsTable would fail on an existing table


def test_identical_replay_changes_no_row(gold_spark) -> None:
    spark = GoldSpark()
    gp, model = probe(RUN_A)
    write_all(gold_spark, spark, gp, model)
    before = snapshot(spark, gp)
    gp_b, again = probe(RUN_B)
    changes = write_all(gold_spark, spark, gp_b, again)
    assert set(changes.values()) == {(0, 0, 0)}
    # gold_run_id still names the run that last changed each row.
    assert snapshot(spark, gp) == before
    assert {r[gs.RUN_ID_COLUMN] for r in stored(spark, gp, "dim_document")} == {RUN_A}


def test_a_dated_write_replaces_only_its_reporting_date(gold_spark) -> None:
    spark = GoldSpark()
    other_day = date(2026, 3, 2)
    write_all(gold_spark, spark, *probe(RUN_A))
    write_all(gold_spark, spark, *probe(RUN_B, other_day))
    gp, model = probe(RUN_C)
    kept = [r for r in snapshot(spark, gp)["document_summary"]
            if r["reporting_date"] == other_day]  # fmt: skip
    rows = [dict(r) for r in model.frames["document_summary"]]
    groups = {(r["department_id"], r["document_status"]): r for r in rows}
    rows.remove(groups["GD1", "EXPIRED"])  # a group that vanished
    groups["GD2", "DRAFT"]["document_count"] = 2  # a group that changed
    new = dict(groups["GD2", "ARCHIVED"], department_id="GD1")  # a new group
    rows.append(new)
    store = gold_spark.SparkGoldStore(spark, gp)
    counts = store.write("document_summary", rows)
    assert counts == {"inserted": 1, "updated": 1, "deleted": 1}
    assert store.stored_problems("document_summary", len(rows), model.bounds) == []
    today = {(r["department_id"], r["document_status"]): r
             for r in stored(spark, gp, "document_summary")
             if r["reporting_date"] == gs.PROBE_DATE}  # fmt: skip
    assert ("GD1", "EXPIRED") not in today  # no stale aggregate is left behind
    assert today["GD2", "DRAFT"]["document_count"] == 2
    assert today["GD2", "DRAFT"][gs.RUN_ID_COLUMN] == RUN_C
    assert today["GD1", "ACTIVE"][gs.RUN_ID_COLUMN] == RUN_A  # unchanged group
    assert [r for r in stored(spark, gp, "document_summary")
            if r["reporting_date"] == other_day] == kept  # fmt: skip


def test_dimensions_and_event_facts_are_never_deleted(gold_spark) -> None:
    spark = GoldSpark()
    gp, model = probe()
    write_all(gold_spark, spark, gp, model)
    store = gold_spark.SparkGoldStore(spark, gp)
    for table in ("dim_department", "dim_employee", "dim_document",
                  "fact_document_activity", "fact_document_workflow"):  # fmt: skip
        statement = store.merge_statement(table, "v")
        assert "DELETE" not in statement and "<=>" in statement
        rows = model.frames[table][1:]  # a row Silver no longer has
        assert store.write(table, rows) == {"inserted": 0, "updated": 0, "deleted": 0}
        assert len(stored(spark, gp, table)) == len(model.frames[table])
        # The stored-row check reports it, so the attempt cannot pass silently.
        assert store.stored_problems(table, len(rows), model.bounds) == [
            f"{table}: {len(rows) + 1} rows stored, {len(rows)} expected"
        ]


def test_dim_date_is_insert_only_and_grows_with_new_years(gold_spark) -> None:
    spark = GoldSpark()
    gp, model = probe()
    write_all(gold_spark, spark, gp, model)
    store = gold_spark.SparkGoldStore(spark, gp)
    statement = store.merge_statement("dim_date", "v")
    assert "UPDATE" not in statement and "DELETE" not in statement
    first = len(stored(spark, gp, "dim_date"))
    wider = gs.dim_date_rows((date(2019, 1, 1), date(2027, 12, 31)), RUN_B)
    assert store.write("dim_date", wider) == {"inserted": 730, "updated": 0,
                                              "deleted": 0}  # fmt: skip
    assert len(stored(spark, gp, "dim_date")) == first + 730
    assert {r[gs.RUN_ID_COLUMN] for r in stored(spark, gp, "dim_date")
            if r["calendar_date"] == gs.PROBE_DATE} == {RUN_A}  # fmt: skip
    assert store.stored_problems("dim_date", first, model.bounds) == []


def test_stored_check_finds_repeated_keys(gold_spark) -> None:
    spark = GoldSpark()
    gp, model = probe()
    write_all(gold_spark, spark, gp, model)
    store = gold_spark.SparkGoldStore(spark, gp)
    rows = stored(spark, gp, "expiry_summary")
    rows.append(dict(rows[0]))
    assert store.stored_problems("expiry_summary", 7, model.bounds) == [
        "expiry_summary: 8 rows stored, 7 expected",
        "expiry_summary: 1 repeated ['reporting_date', 'expiry_bucket'] values",
    ]


def test_empty_tables_are_written_without_rows(gold_spark) -> None:
    spark = GoldSpark()
    gp, model = probe()
    store = gold_spark.SparkGoldStore(spark, gp)
    store.ensure_tables(("fact_document_workflow", "workflow_summary"))
    for table in ("fact_document_workflow", "workflow_summary"):
        assert store.write(table, []) == {"inserted": 0, "updated": 0, "deleted": 0}
        assert store.stored_problems(table, 0, model.bounds) == []


def test_run_log_is_insert_only_and_keeps_every_attempt(gold_spark) -> None:
    spark = GoldSpark()
    report, model = completed_report()
    from tests.unit.test_gold_support import GOLD_UTC

    gp = gparams("small", "b1", RUN_A)
    store = gold_spark.SparkGoldStore(spark, gp)
    store.ensure_tables(tuple(model.frames))
    store.record([report.event(gs.STARTED, GOLD_UTC)])
    outputs = [report.output(t, len(rows), {"inserted": len(rows)}, GOLD_UTC)
               for t, rows in model.frames.items()]  # fmt: skip
    store.record(outputs + report.rule_rows + [report.event(gs.COMPLETED, GOLD_UTC)])
    runs = spark.tables[_plain(gp.runs_table)]["rows"]
    assert (runs[0]["item"], runs[0]["status"]) == (gs.ALL, gs.STARTED)
    assert (runs[-1]["item"], runs[-1]["status"]) == (gs.ALL, gs.COMPLETED)
    written = [r for r in runs if r["status"] == gs.WRITTEN]
    assert {r["item"] for r in written} == set(model.frames)
    before = [dict(r) for r in runs]
    store.record([report.event(gs.COMPLETED, GOLD_UTC, "again")])  # same key
    assert runs == before
    replay = dataclasses.replace(report, base=report.base | {"run_id": RUN_B})
    store.record([replay.event(gs.STARTED, GOLD_UTC)])
    assert {r["run_id"] for r in runs} == {report.base["run_id"], RUN_B}
    assert len({tuple(r[k] for k in gs.RUN_KEY) for r in runs}) == len(runs)


def test_demo_creates_only_the_tables_it_can_fill(gold_spark) -> None:
    spark = GoldSpark()
    gp = gparams("demo", "demo-live-001", RUN_A)
    store = gold_spark.SparkGoldStore(spark, gp)
    store.ensure_tables(gs.active_tables(gp.datasets))
    created = {name.rsplit(".", 1)[1] for name in spark.created}
    assert created == set(gs.active_tables(gp.datasets)) | {gs.RUNS_TABLE}
    assert "fact_document_workflow" not in created
    assert "workflow_summary" not in created


def test_merge_statements_are_scoped_and_null_safe(gold_spark) -> None:
    gp = gparams("small", "b1", RUN_A)
    store = gold_spark.SparkGoldStore(GoldSpark(), gp)
    dated = store.merge_statement("ownership_summary", "v")
    assert "t.`department_id` <=> s.`department_id`" in dated
    assert dated.endswith(
        "WHEN NOT MATCHED BY SOURCE AND t.`reporting_date` = DATE'2026-12-30' "
        "THEN DELETE"
    )
    assert "NOT (t.`gold_run_id` <=> s.`gold_run_id`)" not in dated  # lineage only
    assert "t.`gold_run_id` = s.`gold_run_id`" in dated  # set when a row changes
    assert store.scope("ownership_summary", None) == (
        "`reporting_date` = DATE'2026-12-30'"
    )
    assert store.scope("dim_employee", None) is None


def test_merge_counts_read_delta_metrics(gold_spark) -> None:
    metrics = GoldFrame(GoldSpark(), [{"num_inserted_rows": 2, "num_updated_rows": 1,
                                       "num_deleted_rows": 0}], None)  # fmt: skip
    assert gold_spark.merge_counts(metrics) == {"inserted": 2, "updated": 1,
                                                "deleted": 0}  # fmt: skip
    assert gold_spark.merge_counts(None) == dict.fromkeys(
        ("inserted", "updated", "deleted")
    )


def test_values_fit_the_schema_exactly(gold_spark) -> None:
    _, model = probe()
    for table, spec in gs.TABLES.items():
        for name, kind in spec.columns:
            allowed = {"double": float, "int": int, "bigint": int, "boolean": bool}
            if kind not in allowed:
                continue
            for row in model.frames[table]:
                assert row[name] is None or type(row[name]) is allowed[kind], (
                    table,
                    name,
                    row[name],
                )
    # The stand-in refuses what PySpark refuses, so the checks above matter.
    schema = gold_spark.struct_type([("mean_approval_seconds", "double")])
    with pytest.raises(TypeError, match="can not accept"):
        GoldSpark().createDataFrame([(3600,)], schema)
