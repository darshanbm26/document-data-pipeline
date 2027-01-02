"""Regression tests for the T8 audit write path (``quality_spark.py``), no Spark.

Live failure on Databricks: ``03_quality`` evaluated correctly, then the
write cell raised ``KeyError: 'double'``. ``write_results`` called the
``ensure_table`` inherited from the T7 ``SparkSilverStore``, whose schema
builder uses ``silver_spark.SPARK_TYPES`` (no ``double``), while
``data_quality_results`` has two DOUBLE columns.

PySpark is not installed locally (and must not be). These tests import the
real ``quality_spark`` and ``silver_spark`` modules against a minimal
stand-in for the few ``pyspark`` names they use at import time and in the
write path. The stand-in types check Python values the way PySpark's
``createDataFrame`` schema verification does (a DOUBLE column refuses an
``int``), and a fake session records table creation, temp views and an
insert-only ``MERGE``. This exercises the real schema-building and write
code; it is not a Spark or Delta run.
"""

from __future__ import annotations

import re
import sys
import types
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest

from notebooks import quality_support as qs
from notebooks import silver_support as ss
from tests.unit.test_quality_support import (
    DEMO,
    QUALITY_REPLAY,
    QUALITY_RUN,
    demo_inputs,
    evaluate,
    evidence,
    params,
    silver,
)

NOTEBOOKS = Path(__file__).resolve().parents[2] / "notebooks"
# Names the notebooks import as top-level modules inside Databricks.
TOP_LEVEL = ("bronze_support", "silver_support", "silver_spark", "quality_support",
             "quality_spark")  # fmt: skip


# --- A minimal pyspark stand-in -----------------------------------------------------


class _Type:
    name = ""
    accepted: tuple[type, ...] = ()

    def simpleString(self) -> str:  # noqa: N802 - PySpark's spelling
        return self.name

    def accepts(self, value: Any) -> bool:
        return value is None or isinstance(value, self.accepted)

    def __eq__(self, other: object) -> bool:
        return type(self) is type(other)

    def __hash__(self) -> int:
        return hash(type(self))


def _simple(name: str, accepted: tuple[type, ...]) -> type:
    return type(name, (_Type,), {"name": name.removesuffix("Type").lower(),
                                 "accepted": accepted})  # fmt: skip


StringType = _simple("StringType", (str,))
IntegerType = _simple("IntegerType", (int,))
LongType = _simple("LongType", (int,))
LongType.name = "bigint"
IntegerType.name = "int"
DoubleType = _simple("DoubleType", (float,))  # as PySpark: an int is refused
BooleanType = _simple("BooleanType", (bool,))
DateType = _simple("DateType", (date,))
TimestampType = _simple("TimestampType", (datetime,))


class ArrayType(_Type):
    def __init__(self, element: _Type, contains_null: bool = True) -> None:
        self.element = element
        self.name = f"array<{element.simpleString()}>"

    def accepts(self, value: Any) -> bool:
        return value is None or (
            isinstance(value, list | tuple)
            and all(self.element.accepts(v) for v in value)
        )


class StructField:
    def __init__(self, name: str, data_type: _Type, nullable: bool = True) -> None:
        self.name, self.dataType, self.nullable = name, data_type, nullable


class StructType:
    def __init__(self, fields: list[StructField]) -> None:
        self.fields = fields

    def __iter__(self):
        return iter(self.fields)


class _Col:
    def __init__(self, name: str) -> None:
        self.name = name

    def __eq__(self, other: object):  # type: ignore[override]
        return lambda row: row[self.name] == other


def _pyspark_modules() -> dict[str, types.ModuleType]:
    pyspark = types.ModuleType("pyspark")
    sql = types.ModuleType("pyspark.sql")
    functions = types.ModuleType("pyspark.sql.functions")
    spark_types = types.ModuleType("pyspark.sql.types")
    classes = (StringType, IntegerType, LongType, DoubleType, BooleanType, DateType)
    for cls in (*classes, TimestampType, ArrayType, StructField, StructType):
        setattr(spark_types, cls.__name__, cls)
    functions.col = _Col
    sql.Column = sql.DataFrame = sql.Window = object
    sql.functions, sql.types = functions, spark_types
    pyspark.sql = sql
    return {
        "pyspark": pyspark,
        "pyspark.sql": sql,
        "pyspark.sql.functions": functions,
        "pyspark.sql.types": spark_types,
    }


@pytest.fixture
def quality_spark(monkeypatch: pytest.MonkeyPatch):
    """The real quality_spark module, imported as in Databricks (top level)."""
    for name, module in _pyspark_modules().items():
        monkeypatch.setitem(sys.modules, name, module)
    for name in TOP_LEVEL:
        monkeypatch.delitem(sys.modules, name, raising=False)
    monkeypatch.syspath_prepend(str(NOTEBOOKS))
    import quality_spark as module  # noqa: PLC0415

    yield module
    for name in TOP_LEVEL:
        sys.modules.pop(name, None)


# --- A fake session: catalog, writer, temp views, insert-only MERGE -----------------


def _plain(name: str) -> str:
    return name.replace("`", "")


class FakeFrame:
    def __init__(self, spark: FakeSpark, rows: list[dict], schema: StructType) -> None:
        self.spark, self.rows, self.schema = spark, rows, schema

    @property
    def write(self) -> FakeFrame:
        return self

    def format(self, name: str) -> FakeFrame:
        self.spark.formats.append(name)
        return self

    def saveAsTable(self, name: str) -> None:  # noqa: N802 - PySpark's spelling
        if _plain(name) in self.spark.tables:  # default mode: fail if it exists
            raise RuntimeError(f"table {name} already exists")
        self.spark.tables[_plain(name)] = {"schema": self.schema, "rows": []}
        self.spark.created.append(_plain(name))

    def createOrReplaceTempView(self, name: str) -> None:  # noqa: N802
        self.spark.views[name] = self

    def where(self, predicate) -> FakeFrame:
        return FakeFrame(
            self.spark, [r for r in self.rows if predicate(r)], self.schema
        )

    def count(self) -> int:
        return len(self.rows)


class FakeCatalog:
    def __init__(self, spark: FakeSpark) -> None:
        self.spark = spark

    def tableExists(self, name: str) -> bool:  # noqa: N802
        return name in self.spark.tables

    def dropTempView(self, name: str) -> None:  # noqa: N802
        self.spark.views.pop(name)


class FakeSpark:
    def __init__(self) -> None:
        self.tables: dict[str, dict[str, Any]] = {}
        self.views: dict[str, FakeFrame] = {}
        self.created: list[str] = []
        self.formats: list[str] = []
        self.statements: list[str] = []
        self.catalog = FakeCatalog(self)

    def createDataFrame(self, data, schema: StructType) -> FakeFrame:  # noqa: N802
        """Checks every value against its field type, as PySpark's verifySchema."""
        rows = []
        for values in data:
            assert len(values) == len(schema.fields)
            for value, f in zip(values, schema.fields, strict=True):
                if not f.dataType.accepts(value):
                    raise TypeError(
                        f"field {f.name}: {f.dataType.simpleString()} can not accept "
                        f"{value!r} in type {type(value).__name__}"
                    )
            rows.append({f.name: v for f, v in zip(schema.fields, values, strict=True)})
        return FakeFrame(self, rows, schema)

    def sql(self, text: str) -> None:
        self.statements.append(text)
        merge = re.fullmatch(
            r"MERGE INTO (\S+) AS t USING `(\w+)` AS s ON (.+) "
            r"WHEN NOT MATCHED THEN INSERT \*",
            text,
        )
        assert merge, f"unexpected statement: {text}"
        table = self.tables[_plain(merge.group(1))]
        source = self.views[merge.group(2)]
        keys = re.findall(r"t\.`(\w+)` = s\.`\1`", merge.group(3))
        assert [f.name for f in source.schema] == [f.name for f in table["schema"]]
        stored = {tuple(r[k] for k in keys) for r in table["rows"]}
        for row in source.rows:
            if tuple(row[k] for k in keys) not in stored:
                table["rows"].append(dict(row))

    def table(self, name: str) -> FakeFrame:
        entry = self.tables[_plain(name)]
        return FakeFrame(self, entry["rows"], entry["schema"])


def _report(run_id: str = QUALITY_RUN) -> tuple[ss.SilverParameters, qs.QualityReport]:
    p = params("demo", "demo-live-001", run_id)
    result = silver(demo_inputs(), DEMO)
    return p, evaluate(evidence(result, p), p)


def _write(module, spark: FakeSpark, p, report) -> Any:
    store = module.SparkQualityStore(spark, p)
    store.write_results(report.rows)
    return store


# --- Tests ----------------------------------------------------------------------------


def test_every_quality_column_type_is_supported(quality_spark) -> None:
    kinds = {kind for _, kind in qs.QUALITY_COLUMNS}
    assert kinds <= set(quality_spark.SPARK_TYPES)
    schema = quality_spark.struct_type(list(qs.QUALITY_COLUMNS))
    assert [(f.name, f.dataType.simpleString()) for f in schema] == list(
        qs.QUALITY_COLUMNS
    )
    assert all(f.nullable for f in schema)
    # T7 tables keep using the Silver type map, unchanged.
    silver_spark = sys.modules["silver_spark"]
    for table in (*ss.DATASET_ORDER, ss.QUARANTINE_TABLE, ss.RUN_TABLE):
        used = {kind for _, kind in ss.expected_table_columns(table)}
        assert used <= set(silver_spark.SPARK_TYPES)


def test_missing_audit_table_is_created_and_written(quality_spark) -> None:
    """The live failure: KeyError 'double' while creating data_quality_results."""
    spark = FakeSpark()
    p, report = _report()
    store = _write(quality_spark, spark, p, report)
    table = _plain(qs.quality_table(p))
    assert spark.created == [table]
    assert spark.formats == ["delta"]
    created = spark.tables[table]["schema"]
    assert [(f.name, f.dataType.simpleString()) for f in created] == list(
        qs.QUALITY_COLUMNS
    )
    assert len(spark.tables[table]["rows"]) == len(report.rows)
    assert store.written_rows() == len(report.rows)
    assert spark.views == {}  # the temp view is dropped


def test_existing_compatible_table_is_not_recreated(quality_spark) -> None:
    spark = FakeSpark()
    p, report = _report()
    quality_spark.SparkQualityStore(spark, p).ensure_table(
        qs.quality_table(p), list(qs.QUALITY_COLUMNS)
    )
    _write(quality_spark, spark, p, report)
    assert spark.created == [_plain(qs.quality_table(p))]  # once, not twice
    assert len(spark.tables[_plain(qs.quality_table(p))]["rows"]) == len(report.rows)


def test_merge_is_insert_only_and_keeps_stored_rows(quality_spark) -> None:
    spark = FakeSpark()
    p, report = _report()
    _write(quality_spark, spark, p, report)
    table = spark.tables[_plain(qs.quality_table(p))]
    before = [dict(r) for r in table["rows"]]
    changed = [dict(r, detail="changed", status=qs.FAIL) for r in report.rows]
    quality_spark.SparkQualityStore(spark, p).write_results(changed)
    assert table["rows"] == before  # same keys: nothing inserted, nothing updated
    (statement, _) = spark.statements
    assert "WHEN NOT MATCHED THEN INSERT *" in statement
    assert "UPDATE" not in statement and "DELETE" not in statement
    for key in qs.QUALITY_KEY:
        assert f"t.`{key}` = s.`{key}`" in statement


def test_replay_adds_a_new_attempt_and_preserves_history(quality_spark) -> None:
    spark = FakeSpark()
    p, report = _report()
    _write(quality_spark, spark, p, report)
    table = spark.tables[_plain(qs.quality_table(p))]
    first = [dict(r) for r in table["rows"]]
    p2, replay = _report(QUALITY_REPLAY)
    store = _write(quality_spark, spark, p2, replay)
    assert len(table["rows"]) == len(first) + len(replay.rows)
    assert table["rows"][: len(first)] == first
    assert store.written_rows() == len(replay.rows)
    assert {r["run_id"] for r in table["rows"]} == {QUALITY_RUN, QUALITY_REPLAY}


def test_doubles_are_floats_or_null_and_ints_would_be_refused(quality_spark) -> None:
    _, report = _report()
    measured = [r["measured_value"] for r in report.rows]
    assert None in measured and any(isinstance(v, float) for v in measured)
    for row in report.rows:
        for name in ("measured_value", "threshold"):
            assert row[name] is None or type(row[name]) is float
        for name in ("evaluated", "failed"):
            assert row[name] is None or type(row[name]) is int
    # The stand-in refuses what PySpark refuses, so the checks above matter.
    schema = quality_spark.struct_type([("measured_value", "double")])
    with pytest.raises(TypeError, match="can not accept 0"):
        FakeSpark().createDataFrame([(0,)], schema)


def test_result_values_fit_the_schema_for_every_outcome(quality_spark) -> None:
    """Rows with SKIPPED, NOT_EVALUATED, thresholds and samples all convert."""
    p = params("demo", "demo-live-001")
    result = silver(demo_inputs(documents=[]), DEMO)  # empty: NOT_EVALUATED rows
    ev = evidence(result, p)
    ev.silver_events = []  # missing evidence: many NULL counts
    report = qs.evaluate(p, ev, datetime(2027, 1, 3, tzinfo=UTC))
    assert {r["status"] for r in report.rows} >= {qs.SKIPPED, qs.NOT_EVALUATED}
    spark = FakeSpark()
    _write(quality_spark, spark, p, report)
    assert len(spark.tables[_plain(qs.quality_table(p))]["rows"]) == len(report.rows)
