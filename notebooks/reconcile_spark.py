"""Spark and Delta side of the reconciliation notebook (Databricks only, T9).

A plain Python module imported by ``04_reconcile.py``. It receives the
notebook's existing ``spark`` session and never creates one.

- ``measure`` computes, with DataFrame joins, aggregations and windows, the
  same facts as ``reconcile_support.measure``: rows from other batches,
  repeated document IDs, evaluated counts and the findings. No Python UDF or
  ``toPandas`` is used; only aggregates and the findings reach the driver.
- ``parity_check`` runs both engines on the synthetic probe state before
  anything is written and reports any difference.
- ``SparkReconcileStore`` reads the delivery log, the Silver run log, the T8
  quality results, the compared Silver tables and the quarantine (all read
  only). It writes findings to ``<silver>.reconciliation_results`` and the
  attempt's run log to ``<audit>.reconciliation_runs``, each with an
  insert-only ``MERGE``. Missing tables are created with the T8 type map,
  which covers every column type used here (the T8 live failure was a type
  map without ``double``: ``KeyError: 'double'``).

PySpark is not installed locally: the write path is tested with a stand-in
(``tests/unit/test_reconcile_spark_write.py``) and the engine by the
notebook's self-check in Databricks.
"""

from __future__ import annotations

from typing import Any

import bronze_support as bs
import quality_spark
import quality_support as qs
import reconcile_support as rs
import silver_spark
import silver_support as ss
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

SPARK_TYPES = quality_spark.SPARK_TYPES


def struct_type(columns: list[tuple[str, str]]):
    return quality_spark.struct_type(columns)


def _null(kind: str = "string") -> Column:
    return F.lit(None).cast(kind)


def _empty() -> Column:
    return F.array().cast("array<string>")


def _finding(frame: DataFrame, rule: str, values: dict[str, Column]) -> DataFrame:
    """Finding rows with every structured column, as reconcile_support.finding."""
    defaults: dict[str, Column] = {}
    for name, kind in rs.FINDING_COLUMNS:
        defaults[name] = _empty() if kind == "array<string>" else _null(kind)
    defaults["rule_code"] = F.lit(rule)
    return frame.select(
        *[values.get(n, defaults[n]).cast(k).alias(n) for n, k in rs.FINDING_COLUMNS]
    )


def _payload_document_id() -> Column:
    """reconcile_support.payload_document_id: $.document_id, trimmed as Silver."""
    return silver_spark._trimmed(
        F.get_json_object(F.col("original_payload"), "$.document_id")
    )


def counterparts(quarantine: DataFrame, batch_id: str) -> DataFrame:
    """dataset, _qdoc, counterpart_keys, counterpart_reasons of this batch."""
    sample = F.coalesce(
        F.col("business_key"),
        F.concat(
            F.lit("row "),
            F.coalesce(F.col("source_row_position").cast("string"), F.lit("None")),
        ),
    )
    reasons = F.coalesce(F.col("reason_codes"), _empty())
    return (
        quarantine.where(
            (F.col("batch_id") == batch_id) & F.col("dataset").isin(*rs.DMS_RMS)
        )
        .select(
            "dataset",
            _payload_document_id().alias("_qdoc"),
            sample.alias("_qkey"),
            reasons.alias("_qreasons"),
        )
        .where(F.col("_qdoc").isNotNull())
        .groupBy("dataset", "_qdoc")
        .agg(
            F.array_sort(F.array_distinct(F.collect_list("_qkey"))).alias(
                "counterpart_keys"
            ),
            F.array_sort(
                F.array_distinct(F.flatten(F.collect_list("_qreasons")))
            ).alias("counterpart_reasons"),
        )
    )


def _dms_rms(
    facts: rs.ReconcileFacts,
    documents: DataFrame,
    records: DataFrame,
    held: DataFrame,
) -> list[DataFrame]:
    docs = documents.select(
        F.col("document_id").alias("_d"), F.col("document_status").alias("_s")
    )
    recs = records.select(
        F.col("document_id").alias("_r"),
        F.col("record_id").alias("_rid"),
        F.col("archive_status").alias("_a"),
    )
    joined = docs.join(recs, F.col("_d") == F.col("_r"), "full_outer")
    both = F.col("_d").isNotNull() & F.col("_r").isNotNull()
    dms_only = F.col("_d").isNotNull() & F.col("_r").isNull()
    conflict = silver_spark._any(
        [(F.col("_s") == s) & (F.col("_a") == a) for s, a in rs.ARCHIVE_CONFLICTS]
    )
    status, archive = rs.COMPATIBLE_ARCHIVE
    counts = joined.agg(
        quality_spark._count(both).alias("pairs"),
        quality_spark._count(
            both & (F.col("_s") == status) & (F.col("_a") == archive)
        ).alias("compatible"),
        quality_spark._count(
            dms_only & F.col("_s").isin(*rs.OPTIONAL_REGISTRATION)
        ).alias("optional"),
    ).first()
    required = documents.where(
        F.col("document_status").isin(*rs.REQUIRED_REGISTRATION)
    ).count()
    record_rows = records.count()
    facts.evaluated.update(
        ARCHIVE_CONFLICT=int(counts["pairs"]),
        MISSING_RMS=required,
        QUARANTINED_RMS=required,
        MISSING_DMS=record_rows,
        QUARANTINED_DMS=record_rows,
    )
    facts.notes.update(
        {
            rs.OPTIONAL_ABSENT: int(counts["optional"]),
            rs.COMPATIBLE_PAIRS: int(counts["compatible"]),
        }
    )

    def side(dataset: str) -> DataFrame:
        return held.where(F.col("dataset") == dataset).select(
            F.col("_qdoc").alias("_c"), "counterpart_keys", "counterpart_reasons"
        )

    conflicts = _finding(
        joined.where(both & conflict),
        "ARCHIVE_CONFLICT",
        {
            "document_id": F.col("_d"),
            "record_id": F.col("_rid"),
            "dms_document_status": F.col("_s"),
            "rms_archive_status": F.col("_a"),
        },
    )
    no_rms = joined.where(dms_only & F.col("_s").isin(*rs.REQUIRED_REGISTRATION)).join(
        side("records"), F.col("_d") == F.col("_c"), "left"
    )
    dms_values = {"document_id": F.col("_d"), "dms_document_status": F.col("_s")}
    no_dms = joined.where(F.col("_r").isNotNull() & F.col("_d").isNull()).join(
        side("documents"), F.col("_r") == F.col("_c"), "left"
    )
    rms_values = {
        "document_id": F.col("_r"),
        "record_id": F.col("_rid"),
        "rms_archive_status": F.col("_a"),
    }
    held_values = {
        "counterpart_keys": F.col("counterpart_keys"),
        "counterpart_reasons": F.col("counterpart_reasons"),
    }
    return [
        conflicts,
        _finding(no_rms.where(F.col("_c").isNull()), "MISSING_RMS", dms_values),
        _finding(
            no_rms.where(F.col("_c").isNotNull()),
            "QUARANTINED_RMS",
            {**dms_values, **held_values, "counterpart_dataset": F.lit("records")},
        ),
        _finding(no_dms.where(F.col("_c").isNull()), "MISSING_DMS", rms_values),
        _finding(
            no_dms.where(F.col("_c").isNotNull()),
            "QUARANTINED_DMS",
            {**rms_values, **held_values, "counterpart_dataset": F.lit("documents")},
        ),
    ]


def _versions(
    facts: rs.ReconcileFacts, documents: DataFrame, versions: DataFrame
) -> DataFrame:
    highest = (
        versions.where(
            F.col("document_id").isNotNull() & F.col("version_number").isNotNull()
        )
        .select(F.col("document_id").alias("_vd"), "version_number")
        .groupBy("_vd")
        .agg(F.max("version_number").alias("_max"))
    )
    compared = documents.select("document_id", "current_version").join(
        highest, F.col("document_id") == F.col("_vd"), "left"
    )
    facts.evaluated["VERSION_MISMATCH"] = documents.count()
    return _finding(
        compared.where(~F.col("current_version").eqNullSafe(F.col("_max"))),
        "VERSION_MISMATCH",
        {
            "document_id": F.col("document_id"),
            "dms_current_version": F.col("current_version"),
            "max_version_number": F.col("_max"),
        },
    )


def _sequences(facts: rs.ReconcileFacts, activities: DataFrame) -> DataFrame:
    """Decisions without an earlier submission in the same document and workflow.

    Earlier means before in (activity_timestamp, activity_id) order, inside
    the partition of one document and workflow; events without a workflow
    are one partition, and a decision there is always invalid.
    """
    kind = F.col("activity_type")
    earlier = (
        Window.partitionBy("document_id", "workflow_id")
        .orderBy("activity_timestamp", "activity_id")
        .rowsBetween(Window.unboundedPreceding, -1)
    )
    is_decision = F.coalesce(kind.isin(*rs.DECISIONS), F.lit(False))

    def before(condition: Column) -> Column:
        counted = F.sum(F.when(condition, F.lit(1)).otherwise(F.lit(0))).over(earlier)
        return F.coalesce(counted, F.lit(0))

    events = activities.select(
        "activity_id",
        "document_id",
        "workflow_id",
        "activity_type",
        "activity_timestamp",
    )
    events = events.withColumn("_submitted", before(kind == rs.SUBMITTED)).withColumn(
        "_decided", before(is_decision)
    )
    decisions = events.where(is_decision)
    facts.evaluated["INVALID_SEQUENCE"] = decisions.count()
    invalid = decisions.where(
        F.col("workflow_id").isNull()
        | (F.col("_submitted") == 0)
        | (F.col("_decided") > 0)
    )
    grouped = invalid.groupBy("document_id").agg(
        F.array_sort(F.array_distinct(F.collect_list("workflow_id"))).alias("_w"),
        F.array_sort(F.array_distinct(F.collect_list("activity_id"))).alias("_e"),
    )
    return _finding(
        grouped,
        "INVALID_SEQUENCE",
        {
            "document_id": F.col("document_id"),
            "workflow_ids": F.col("_w"),
            "activity_ids": F.col("_e"),
        },
    )


def measure(
    tables: dict[str, DataFrame], quarantine: DataFrame, batch_id: str
) -> rs.ReconcileFacts:
    """Spark engine: the facts of reconcile_support.measure."""
    facts = rs.ReconcileFacts()
    for dataset, frame in tables.items():
        key = list(ss.DATASETS[dataset].key)
        flagged = frame.withColumn(
            "_foreign", ~F.col("batch_id").eqNullSafe(F.lit(batch_id))
        )
        row = flagged.agg(
            F.count(F.lit(1)).alias("rows"),
            quality_spark._count(F.col("_foreign")).alias("foreign"),
        ).first()
        failed = int(row["foreign"])
        keys = quality_spark._samples(flagged, "_foreign", key) if failed else ()
        facts.foreign[dataset] = qs.Measure(int(row["rows"]), failed, keys)
    found: list[DataFrame] = []
    if all(d in tables for d in rs.DMS_RMS):
        for dataset in rs.DMS_RMS:
            facts.keys[dataset] = quality_spark._group_measure(
                tables[dataset], ["document_id"], secondary=False
            )
        held = counterparts(quarantine, batch_id)
        found += _dms_rms(facts, tables["documents"], tables["records"], held)
    if "documents" in tables and "document_versions" in tables:
        found.append(_versions(facts, tables["documents"], tables["document_versions"]))
    if "document_activities" in tables:
        found.append(_sequences(facts, tables["document_activities"]))
    rows: list[dict[str, Any]] = []
    for frame in found:
        rows += [row.asDict() for row in frame.collect()]
    for row in rows:
        for name in rs.ARRAY_FIELDS:
            row[name] = list(row[name] or [])
    facts.findings = rs.sort_findings(rows)
    return facts


def parity_check(spark) -> list[str]:
    """Both engines on the synthetic probe state; an empty list means equal."""
    tables, quarantine = rs.probe_state()
    expected = rs.measure(tables, quarantine, ss.PROBE_BATCH)
    frames = {
        d: silver_spark._frame(spark, rows, ss.silver_columns(d))
        for d, rows in tables.items()
    }
    q_frame = silver_spark._frame(spark, quarantine, list(ss.QUARANTINE_COLUMNS))
    actual = measure(frames, q_frame, ss.PROBE_BATCH)
    problems = []
    for name in ("foreign", "keys", "evaluated", "notes"):
        a, e = getattr(actual, name), getattr(expected, name)
        if a != e:
            problems.append(f"{name}: spark {a}, reference {e}")
    if actual.findings != expected.findings:
        extra = [f for f in actual.findings if f not in expected.findings]
        missing = [f for f in expected.findings if f not in actual.findings]
        problems.append(
            f"findings: spark only {extra[:3]}, reference only {missing[:3]}"
        )
    return problems


class SparkReconcileStore(quality_spark.SparkQualityStore):
    """Read-only evidence for 04_reconcile, and its two output tables.

    ``ensure_table`` is inherited from ``SparkQualityStore``, which builds the
    schema with the T8 type map (a superset of the Silver map).
    """

    def quality_rows(self) -> list[dict[str, Any]] | None:
        """data_quality_results rows of this namespace; None if no table."""
        table = qs.quality_table(self.params)
        if not self.exists(table):
            return None
        rows = (
            self.spark.table(table)
            .where(F.col("silver_namespace") == self.params.namespace)
            .select(*rs.QUALITY_FIELDS)
            .collect()
        )
        return [row.asDict() for row in rows]

    def reconcile_run_ids(self) -> set[str]:
        table = rs.runs_table(self.params)
        if not self.exists(table):
            return set()
        rows = self.spark.table(table).select("run_id").distinct().collect()
        return {row["run_id"] for row in rows}

    def evidence(self) -> rs.ReconcileEvidence:
        params = self.params
        schema: dict[str, list[str]] = {}
        for name in (*rs.compared_datasets(params), ss.QUARANTINE_TABLE):
            schema[name] = self.table_problems(
                params.silver_table(name), ss.expected_table_columns(name)
            )
        return rs.ReconcileEvidence(
            deliveries=self.saved_deliveries(params.batch_id),
            silver_events=self.silver_events(),
            quality_rows=self.quality_rows(),
            schema_problems=schema,
        )

    def frames(self) -> tuple[dict[str, DataFrame], DataFrame]:
        """The compared Silver tables and the quarantine (read only)."""
        params = self.params
        tables = {
            d: self.spark.table(params.silver_table(d))
            for d in rs.compared_datasets(params)
        }
        quarantine = self.current(
            params.silver_table(ss.QUARANTINE_TABLE), list(ss.QUARANTINE_COLUMNS)
        )
        return tables, quarantine

    def ensure_tables(self) -> None:
        self.ensure_table(rs.results_table(self.params), list(rs.RESULT_COLUMNS))
        self.ensure_table(rs.runs_table(self.params), list(rs.RUN_COLUMNS))

    def _insert_only(
        self,
        table: str,
        columns: list[tuple[str, str]],
        rows: list[dict[str, Any]],
        key: tuple[str, ...],
        view: str,
    ) -> None:
        """Insert rows whose key is not stored yet; stored rows never change."""
        frame = self.spark.createDataFrame(
            [tuple(row[n] for n, _ in columns) for row in rows], struct_type(columns)
        )
        name = f"{view}_{self.params.run_id}"
        frame.createOrReplaceTempView(name)
        match = " AND ".join(f"t.`{k}` = s.`{k}`" for k in key)
        try:
            self.spark.sql(
                f"MERGE INTO {table} AS t USING `{name}` AS s ON {match} "
                "WHEN NOT MATCHED THEN INSERT *"
            )
        finally:
            self.spark.catalog.dropTempView(name)

    def record(self, rows: list[dict[str, Any]]) -> None:
        """Run log rows of this attempt (insert only)."""
        self._insert_only(
            rs.runs_table(self.params),
            list(rs.RUN_COLUMNS),
            rows,
            rs.RUN_KEY,
            "reconcile_runs",
        )

    def write_findings(self, rows: list[dict[str, Any]]) -> None:
        self._insert_only(
            rs.results_table(self.params),
            list(rs.RESULT_COLUMNS),
            rows,
            rs.RESULT_KEY,
            "reconcile_results",
        )

    def stored_findings(self) -> int:
        table = rs.results_table(self.params)
        return (
            self.spark.table(table).where(F.col("run_id") == self.params.run_id).count()
        )


def namespace_checks(spark, params: ss.SilverParameters) -> list[bs.Check]:
    return silver_spark.namespace_checks(spark, params)


def run_preflight(spark, raw: dict[str, str], new_run_id):
    return rs.run_preflight(
        raw,
        spark_available=spark is not None,
        new_run_id=new_run_id,
        namespace_checks=lambda params: namespace_checks(spark, params),
        store_factory=lambda params: SparkReconcileStore(spark, params),
    )
