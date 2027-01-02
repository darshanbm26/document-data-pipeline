"""Spark and Delta side of the Bronze notebooks (Databricks only, T6).

A plain Python module imported by ``00_preflight.py`` and ``01_bronze.py``.
It receives the notebook's existing ``spark`` session and never creates one.
Everything it decides comes from ``bronze_support``; this file only reads and
appends Delta tables:

- tables that do not exist are created with the writer's default mode
  (``saveAsTable`` without an explicit mode, which creates the table and
  refuses an existing one); later writes use ``append``;
- nothing is ever overwritten, truncated, updated or deleted;
- identifiers are validated by ``bronze_support`` and backtick-quoted, and
  values are passed through DataFrame filters, never formatted into SQL.

PySpark is not installed locally, so this module is not covered by pytest.
Its behaviour is verified by running the notebooks in Databricks.
"""

from __future__ import annotations

import os
from typing import Any

import bronze_support as bs
from pyspark.sql import functions as F
from pyspark.sql import types as T

SPARK_TYPES = {
    "string": T.StringType,
    "timestamp": T.TimestampType,
    "date": T.DateType,
    "int": T.IntegerType,
    "bigint": T.LongType,
}


def struct_type(columns: list[tuple[str, str]]) -> T.StructType:
    # Every Bronze column is nullable: Bronze stores what arrived and leaves
    # rejection of missing values to Silver.
    return T.StructType(
        [T.StructField(name, SPARK_TYPES[kind](), True) for name, kind in columns]
    )


def short_error(error: Exception) -> str:
    """First line of an error, trimmed, so logs stay readable and sanitized."""
    text = str(error).strip().splitlines()[0] if str(error).strip() else ""
    return f"{type(error).__name__}: {text[:300]}"


def namespace_checks(spark: Any, params: bs.BronzeParameters) -> list[bs.Check]:
    """Catalog, schemas and volume. Nothing is created here."""
    checks: list[bs.Check] = []
    catalog = bs.quote_name(params.catalog)
    try:
        rows = spark.sql(f"SHOW SCHEMAS IN {catalog}").collect()
        schemas = {row[0] for row in rows}
        checks.append(bs.Check("catalog.access", bs.PASS, params.catalog))
    except Exception as error:  # any failure means no access
        checks.append(bs.Check("catalog.access", bs.FAIL, short_error(error)))
        schemas = None
    for role in bs.REQUIRED_SCHEMA_ROLES:
        name = params.schemas[role]
        if schemas is None:
            checks.append(bs.Check(f"schema.{role}", bs.SKIPPED, "catalog unavailable"))
        elif name in schemas:
            checks.append(
                bs.Check(f"schema.{role}", bs.PASS, f"{params.catalog}.{name}")
            )
        else:
            checks.append(
                bs.Check(
                    f"schema.{role}",
                    bs.FAIL,
                    f"{params.catalog}.{name} not found or not visible; create it "
                    "or map the role to an authorized schema",
                )
            )
    root = params.volume_root
    try:
        os.listdir(root)
        checks.append(bs.Check("volume.access", bs.PASS, root))
    except OSError as error:
        checks.append(bs.Check("volume.access", bs.FAIL, short_error(error)))
    return checks


class SparkBronzeStore:
    """Delta storage for ``bronze_support.load_batch`` and ``run_preflight``."""

    def __init__(self, spark: Any, params: bs.BronzeParameters) -> None:
        self.spark = spark
        self.params = params

    def _name(self, dataset: str | None) -> str:
        if dataset is None:
            return self.params.delivery_table
        return self.params.table_name(dataset)

    def _exists(self, name: str) -> bool:
        # tableExists takes a plain dotted name; every part is a validated
        # identifier, so removing the quotes cannot change which table it is.
        return bool(self.spark.catalog.tableExists(name.replace("`", "")))

    def table_problems(self, dataset: str | None) -> list[str]:
        name = self._name(dataset)
        if not self._exists(name):
            return []
        try:
            table_format = self.spark.sql(f"DESCRIBE DETAIL {name}").first()["format"]
        except Exception as error:  # views and others fail
            return [f"cannot describe existing object ({short_error(error)})"]
        if str(table_format).lower() != "delta":
            return [f"exists as {table_format}, not a Delta table"]
        actual = [
            (f.name, f.dataType.simpleString()) for f in self.spark.table(name).schema
        ]
        return bs.column_problems(actual, bs.expected_columns(dataset))

    def saved_deliveries(self, batch_id: str) -> list[dict[str, Any]]:
        name = self._name(None)
        if not self._exists(name):
            return []
        rows = self.spark.table(name).where(F.col("batch_id") == batch_id).collect()
        return [row.asDict() for row in rows]

    def _batch_rows(self, dataset: str, batch_id: str, source_file: str):
        return self.spark.table(self._name(dataset)).where(
            (F.col(bs.BATCH_ID_COLUMN) == batch_id)
            & (F.col(bs.SOURCE_FILE_COLUMN) == source_file)
        )

    def row_stats(self, dataset: str, batch_id: str, source_file: str) -> bs.RowStats:
        if not self._exists(self._name(dataset)):
            return bs.RowStats()
        position = F.col(bs.POSITION_COLUMN)
        row = (
            self._batch_rows(dataset, batch_id, source_file)
            .agg(
                F.count(F.lit(1)).alias("rows"),
                F.countDistinct(position).alias("positions"),
                F.min(position).alias("first"),
                F.max(position).alias("last"),
            )
            .first()
        )
        return bs.RowStats(row["rows"], row["positions"], row["first"], row["last"])

    def ensure_tables(self, datasets: list[str] | tuple[str, ...]) -> None:
        for dataset in (*datasets, None):
            name = self._name(dataset)
            if not self._exists(name):
                schema = struct_type(bs.expected_columns(dataset))
                # Default mode: create the table, fail if it appeared meanwhile.
                (
                    self.spark.createDataFrame([], schema)
                    .write.format("delta")
                    .saveAsTable(name)
                )

    def insert_rows(self, dataset: str, rows: list[tuple], skip_existing: bool):
        columns = bs.bronze_columns(dataset)
        frame = self.spark.createDataFrame(rows, struct_type(columns))
        if skip_existing:
            # Recovery: drop rows whose (batch, file, position) key is already
            # stored, so an interrupted load never inserts a row twice.
            names = [name for name, _ in columns]
            batch_id = rows[0][names.index(bs.BATCH_ID_COLUMN)]
            source_file = rows[0][names.index(bs.SOURCE_FILE_COLUMN)]
            keys = self._batch_rows(dataset, batch_id, source_file).select(
                *bs.WRITE_KEY
            )
            frame = frame.join(keys, list(bs.WRITE_KEY), "left_anti").select(*names)
        frame.write.format("delta").mode("append").saveAsTable(self._name(dataset))

    def record_delivery(self, event: dict[str, Any]) -> None:
        values = tuple(event[name] for name, _ in bs.DELIVERY_COLUMNS)
        (
            self.spark.createDataFrame([values], struct_type(list(bs.DELIVERY_COLUMNS)))
            .write.format("delta")
            .mode("append")
            .saveAsTable(self._name(None))
        )


def run_preflight(spark: Any, raw: dict[str, str]):
    """Shared entry point of both notebooks."""
    return bs.run_preflight(
        raw,
        spark_available=spark is not None,
        namespace_checks=lambda params: namespace_checks(spark, params),
        store_factory=lambda params: SparkBronzeStore(spark, params),
    )
