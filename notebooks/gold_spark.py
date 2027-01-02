"""Spark and Delta side of the Gold notebook (Databricks only, T10).

A plain Python module imported by ``05_gold.py``. It receives the notebook's
existing ``spark`` session and never creates one.

- ``build`` computes, with DataFrame joins and aggregations, the same tables
  and measurements as ``gold_support.build``. Child datasets (versions,
  activities, workflows, findings) are aggregated to one row per document
  before they are joined to documents, and every lookup is reduced to one row
  per key first, so a join can never multiply rows. Only left joins are used
  from a fact to a dimension, so a row with a missing reference is kept. No
  Python UDF or ``toPandas`` is used; only aggregates reach the driver.
- ``parity_check`` runs both engines on the synthetic probe state before
  anything is written and reports any difference.
- ``SparkGoldStore`` reads the upstream evidence (all read only) and writes
  the Gold tables with ``MERGE`` (see ``write``) and the run log to
  ``<audit>.gold_runs`` with an insert-only ``MERGE``. Missing tables are
  created with the T8 type map, which covers ``double`` (the T8 live failure
  was ``KeyError: 'double'``).

PySpark is not installed locally: the write path is tested with a stand-in
(``tests/unit/test_gold_spark_write.py``) and the engine by the notebook's
self-check in Databricks.
"""

from __future__ import annotations

from datetime import date
from typing import Any

import bronze_support as bs
import gold_support as gs
import quality_spark
import quality_support as qs
import reconcile_spark
import reconcile_support as rs
import silver_spark
import silver_support as ss
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

SPARK_TYPES = quality_spark.SPARK_TYPES


def struct_type(columns: list[tuple[str, str]]):
    return quality_spark.struct_type(columns)


def _count(condition: Column) -> Column:
    return quality_spark._count(condition)


def _typed(frame: DataFrame, table: str) -> DataFrame:
    """The table's exact columns, in order, cast to their Gold types."""
    return frame.select(
        *[F.col(n).cast(k).alias(n) for n, k in gs.TABLES[table].columns]
    )


def _lookup(frame: DataFrame, key: str, values: dict[str, str]) -> DataFrame:
    """One row per non-NULL key: ``_<key>``, the smallest value of each column
    (gold_support._lookup) and ``_known`` (always true, for left joins)."""
    return (
        frame.where(F.col(key).isNotNull())
        .groupBy(F.col(key).alias(f"_{key}"))
        .agg(
            *[F.min(column).alias(alias) for alias, column in values.items()],
            F.lit(True).alias("_known"),
        )
    )


def _known(
    frame: DataFrame, column: str, lookup: DataFrame, key: str, flag: str
) -> DataFrame:
    """Left join of ``column`` to a lookup keyed by ``key``: adds ``flag``
    (False when the referenced row is missing; the row itself is kept)."""
    joined = frame.join(
        lookup.select(F.col(f"_{key}").alias("_k"), F.col("_known").alias(flag)),
        F.col(column) == F.col("_k"),
        "left",
    ).drop("_k")
    return joined.withColumn(flag, F.coalesce(F.col(flag), F.lit(False)))


def _date(day: date) -> Column:
    return F.to_date(F.lit(day.isoformat()))


def _bucket(days: Column) -> Column:
    """gold_support.expiry_bucket as a column expression."""
    expression = F.when(days.isNull(), F.lit(gs.NO_DATE)).when(
        days < 0, F.lit(gs.EXPIRED)
    )
    for name, limit in gs.EXPIRY_LIMITS:
        expression = expression.when(days <= limit, F.lit(name))
    return expression.otherwise(F.lit(gs.LATER))


def _workflows(activities: DataFrame, documents: DataFrame, run_id: str) -> DataFrame:
    """fact_document_workflow plus ``_micros``: gold_support.classify_workflow.

    Events are ordered by (activity_timestamp, activity_id): the minimum of a
    struct of those fields is the first event of a kind, so equal times order
    deterministically, as in the reference.
    """
    kind = F.col("activity_type")
    is_submission = kind == rs.SUBMITTED
    is_decision = kind.isin(*rs.DECISIONS)
    event = F.struct(
        F.col("activity_timestamp").alias("ts"),
        F.col("activity_id").alias("id"),
        F.col("performed_by").alias("actor"),
        kind.alias("kind"),
    )
    grouped = (
        activities.where(
            F.col("workflow_id").isNotNull() & kind.isin(*gs.WORKFLOW_TYPES)
        )
        .groupBy("document_id", "workflow_id")
        .agg(
            _count(is_submission).alias("submission_count"),
            _count(is_decision).alias("decision_count"),
            F.min(F.when(is_submission, event)).alias("_s"),
            F.min(F.when(is_decision, event)).alias("_d"),
            F.min("batch_id").alias("batch_id"),
        )
    )
    s_ts, s_id = F.col("_s.ts"), F.col("_s.id")
    d_ts, d_id = F.col("_d.ts"), F.col("_d.id")
    decided_first = (d_ts < s_ts) | ((d_ts == s_ts) & (d_id < s_id))
    decisions, submissions = F.col("decision_count"), F.col("submission_count")
    issue = (
        F.when(decisions > 1, F.lit(gs.MULTIPLE_DECISIONS))
        .when(
            (decisions == 1) & (F.col("_s").isNull() | decided_first),
            F.lit(gs.DECISION_WITHOUT_SUBMISSION),
        )
        .when((decisions == 1) & (submissions > 1), F.lit(gs.REPEATED_SUBMISSION))
    )
    status = (
        F.when(
            F.col("sequence_issue").isin(
                gs.MULTIPLE_DECISIONS, gs.DECISION_WITHOUT_SUBMISSION
            ),
            F.lit(gs.INVALID),
        )
        .when(F.col("sequence_issue") == gs.REPEATED_SUBMISSION, F.lit(gs.AMBIGUOUS))
        .when(decisions == 0, F.lit(gs.PENDING))
        .otherwise(F.col("_d.kind"))
    )
    micros = F.when(
        F.col("workflow_status").isin(gs.APPROVED, gs.REJECTED),
        F.unix_micros(d_ts) - F.unix_micros(s_ts),
    )
    departments = _lookup(documents, "document_id", {"_department": "department_id"})
    frame = (
        grouped.withColumn("sequence_issue", issue)
        .withColumn("workflow_status", status)
        .withColumn("_micros", micros)
        .join(departments, F.col("document_id") == F.col("_document_id"), "left")
    )
    return frame.select(
        "document_id",
        "workflow_id",
        F.col("_department").alias("department_id"),
        "workflow_status",
        "sequence_issue",
        "submission_count",
        "decision_count",
        s_ts.alias("submitted_utc"),
        F.to_date(s_ts).alias("submitted_date"),
        F.col("_s.actor").alias("submitted_by"),
        F.col("_d.kind").alias("decision_type"),
        d_ts.alias("decision_utc"),
        F.to_date(d_ts).alias("decision_date"),
        F.col("_d.actor").alias("decided_by"),
        (F.col("_micros") / F.lit(gs.MICROS)).alias("elapsed_seconds"),
        F.coalesce(F.col("_known"), F.lit(False)).alias("document_known"),
        "batch_id",
        F.lit(run_id).alias(gs.RUN_ID_COLUMN),
        "_micros",
    )


def build(
    spark,
    tables: dict[str, DataFrame],
    findings: DataFrame,
    context: gs.GoldContext,
) -> gs.GoldModel:
    """Spark engine: the tables and measurements of gold_support.build."""
    model = gs.GoldModel()
    run, rd = context.run_id, _date(context.reporting_date)
    departments, employees = tables["departments"], tables["employees"]
    documents = tables["documents"]
    versions = tables.get("document_versions")
    activities = tables.get("document_activities")
    run_column = F.lit(run).alias(gs.RUN_ID_COLUMN)
    frames: dict[str, DataFrame] = {}

    heads = _lookup(employees, "employee_id", {"_head_name": "employee_name"})
    frames["dim_department"] = _typed(
        departments.join(
            heads.select("_employee_id", "_head_name"),
            F.col("department_head_id") == F.col("_employee_id"),
            "left",
        ).select(
            "*",
            F.col("_head_name").alias("department_head_name"),
            run_column,
        ),
        "dim_department",
    )
    frames["dim_employee"] = _typed(
        employees.select(
            "*",
            F.coalesce(F.col("employment_status") == gs.ACTIVE, F.lit(False)).alias(
                "is_active"
            ),
            run_column,
        ),
        "dim_employee",
    )
    frames["dim_document"] = _typed(documents.select("*", run_column), "dim_document")

    names = _lookup(
        departments, "department_id", {"department_name": "department_name"}
    )
    document_ids = _lookup(documents, "document_id", {})
    employee_ids = _lookup(employees, "employee_id", {})
    workflows = None
    if activities is not None:
        activity = activities.select(
            "*", F.to_date("activity_timestamp").alias("activity_date"), run_column
        )
        activity = _known(
            activity, "document_id", document_ids, "document_id", "document_known"
        )
        activity = _known(
            activity, "performed_by", employee_ids, "employee_id", "actor_known"
        )
        frames["fact_document_activity"] = _typed(activity, "fact_document_activity")
        workflows = _workflows(activities, documents, run)
        frames["fact_document_workflow"] = _typed(workflows, "fact_document_workflow")

    # Child datasets aggregated per document before the snapshot (no fan-out).
    snapshot = documents.select(
        "document_id",
        "department_id",
        "owner_id",
        "owner_flag",
        "document_status",
        "expiry_date",
        "current_version",
        "batch_id",
    )

    def per_document(frame: DataFrame, *aggregates: Column) -> None:
        nonlocal snapshot
        counts = (
            frame.where(F.col("document_id").isNotNull())
            .groupBy(F.col("document_id").alias("_pd"))
            .agg(*aggregates)
        )
        snapshot = snapshot.join(
            counts, F.col("document_id") == F.col("_pd"), "left"
        ).drop("_pd")

    def filled(name: str, present: bool) -> Column:
        value = F.coalesce(F.col(name), F.lit(0)) if present else F.lit(None)
        return value.cast("bigint").alias(name)

    if versions is not None:
        per_document(
            versions,
            F.count(F.lit(1)).alias("version_count"),
            F.max("version_number").alias("max_version_number"),
        )
    if activities is not None and workflows is not None:
        per_document(activities, F.count(F.lit(1)).alias("activity_count"))
        per_document(
            workflows,
            F.count(F.lit(1)).alias("workflow_count"),
            _count(F.col("workflow_status") == gs.PENDING).alias(
                "pending_workflow_count"
            ),
        )
    per_document(findings, F.count(F.lit(1)).alias("reconciliation_issue_count"))
    days = F.datediff(F.col("expiry_date"), rd)
    is_active = F.coalesce(F.col("document_status") == gs.ACTIVE, F.lit(False))
    exception = is_active & F.coalesce(F.col("owner_flag") != ss.VALID, F.lit(False))
    has_versions, has_activities = versions is not None, activities is not None
    snapshot = snapshot.select(
        "*",
        rd.alias("reporting_date"),
        is_active.alias("is_active"),
        exception.alias("is_active_ownership_exception"),
        days.alias("days_to_expiry"),
        _bucket(days).alias("expiry_bucket"),
        run_column,
    )
    snapshot = snapshot.select(
        *[c for c in snapshot.columns if c not in _SNAPSHOT_MEASURES],
        filled("version_count", has_versions),
        (
            F.col("max_version_number")
            if has_versions
            else F.lit(None).cast("int").alias("max_version_number")
        ),
        filled("activity_count", has_activities),
        filled("workflow_count", has_activities),
        filled("pending_workflow_count", has_activities),
        filled("reconciliation_issue_count", context.reconciliation_evaluated),
    )
    frames["fact_document_snapshot"] = _typed(snapshot, "fact_document_snapshot")

    tail = [F.lit(context.batch_id).alias("batch_id"), run_column]

    def summary(frame: DataFrame, table: str) -> DataFrame:
        named = frame.join(
            names.select("_department_id", "department_name"),
            F.col("department_id") == F.col("_department_id"),
            "left",
        )
        return _typed(named.select("*", rd.alias("reporting_date"), *tail), table)

    shot = frames["fact_document_snapshot"]
    frames["document_summary"] = summary(
        shot.groupBy("department_id", "document_status").agg(
            F.count(F.lit(1)).alias("document_count")
        ),
        "document_summary",
    )
    frames["ownership_summary"] = summary(
        shot.groupBy("department_id", "owner_flag").agg(
            F.count(F.lit(1)).alias("document_count"),
            _count(F.col("is_active")).alias("active_document_count"),
        ),
        "ownership_summary",
    )
    buckets = spark.createDataFrame(
        [(b, i) for i, b in enumerate(gs.EXPIRY_BUCKETS, start=1)],
        struct_type([("_bucket", "string"), ("bucket_order", "int")]),
    )
    counted = shot.groupBy("expiry_bucket").agg(
        F.count(F.lit(1)).alias("_all"), _count(F.col("is_active")).alias("_active")
    )
    frames["expiry_summary"] = _typed(
        buckets.join(
            counted, F.col("_bucket") == F.col("expiry_bucket"), "left"
        ).select(
            rd.alias("reporting_date"),
            F.col("_bucket").alias("expiry_bucket"),
            "bucket_order",
            F.coalesce(F.col("_all"), F.lit(0)).alias("document_count"),
            F.coalesce(F.col("_active"), F.lit(0)).alias("active_document_count"),
            *tail,
        ),
        "expiry_summary",
    )
    if workflows is not None:
        status = F.col("workflow_status")
        approved = status == gs.APPROVED
        approvals = _count(approved)
        total = F.sum(F.when(approved, F.col("_micros")))
        frames["workflow_summary"] = summary(
            workflows.groupBy("department_id").agg(
                F.count(F.lit(1)).alias("workflow_attempts"),
                *[
                    _count(status == s).alias(f"{s.lower()}_attempts")
                    for s in gs.WORKFLOW_STATUSES
                ],
                # Integer microseconds, divided once: the reference's arithmetic.
                F.when(approvals > 0, total / approvals / F.lit(gs.MICROS)).alias(
                    "mean_approval_seconds"
                ),
            ),
            "workflow_summary",
        )

    model.frames = {n: frames[n] for n in context.tables if n in frames}
    _metrics(model, tables, findings, context)
    model.rule_counts = {
        row["rule_code"]: (int(row["n"]), int(row["docs"]))
        for row in findings.groupBy("rule_code")
        .agg(
            F.count(F.lit(1)).alias("n"),
            F.countDistinct("document_id").alias("docs"),
        )
        .collect()
    }
    model.bounds = _bounds(tables, context.reporting_date)
    gs.add_shared_tables(model, context)
    return model


_SNAPSHOT_MEASURES = (
    "version_count",
    "max_version_number",
    "activity_count",
    "workflow_count",
    "pending_workflow_count",
    "reconciliation_issue_count",
)


def _bounds(tables: dict[str, DataFrame], reporting_date: date) -> tuple[date, date]:
    values: list[date | None] = []
    for dataset, names in gs.DATE_COLUMNS.items():
        if dataset not in tables:
            continue
        days = [F.to_date(F.col(n)) for n in names]
        row = (
            tables[dataset]
            .agg(
                *[F.min(d).alias(f"min{i}") for i, d in enumerate(days)],
                *[F.max(d).alias(f"max{i}") for i, d in enumerate(days)],
            )
            .first()
        )
        values += [row[f"{k}{i}"] for k in ("min", "max") for i in range(len(days))]
    return gs.date_bounds(values, reporting_date)


def _duplicates(frame: DataFrame, key: tuple[str, ...]) -> int:
    """Rows sharing their key with another row (groupBy keeps NULL keys)."""
    row = (
        frame.groupBy(*key)
        .count()
        .where(F.col("count") > 1)
        .agg(F.coalesce(F.sum("count"), F.lit(0)).alias("n"))
        .first()
    )
    return int(row["n"])


def _missing(frame: DataFrame, column: str, lookup: DataFrame, key: str) -> int:
    """Non-NULL references in ``column`` with no row in the lookup."""
    return (
        frame.where(F.col(column).isNotNull())
        .join(lookup, F.col(column) == F.col(f"_{key}"), "left_anti")
        .count()
    )


def _metrics(
    model: gs.GoldModel,
    tables: dict[str, DataFrame],
    findings: DataFrame,
    context: gs.GoldContext,
) -> None:
    m, f = model.metrics, model.frames
    for dataset in gs.silver_inputs(context.datasets):
        m[f"foreign.{dataset}"] = (
            tables[dataset]
            .where(~F.col("batch_id").eqNullSafe(F.lit(context.batch_id)))
            .count()
        )
    for name, frame in f.items():
        m[f"rows.{name}"] = frame.count()
        m[f"duplicates.{name}"] = _duplicates(frame, gs.TABLES[name].key)
    m["snapshot.active"] = f["fact_document_snapshot"].where(F.col("is_active")).count()

    def total(name: str, column: str) -> int:
        row = f[name].agg(F.coalesce(F.sum(column), F.lit(0)).alias("n")).first()
        return int(row["n"])

    for name in ("document_summary", "ownership_summary", "expiry_summary"):
        m[f"totals.{name}"] = total(name, "document_count")
    for name in ("ownership_summary", "expiry_summary"):
        m[f"active.{name}"] = total(name, "active_document_count")
    departments = _lookup(tables["departments"], "department_id", {})
    employees = _lookup(tables["employees"], "employee_id", {})
    m["refs.document_department"] = _missing(
        f["dim_document"], "department_id", departments, "department_id"
    )
    m["refs.document_owner"] = _missing(
        f["dim_document"], "owner_id", employees, "employee_id"
    )
    m["refs.employee_department"] = _missing(
        f["dim_employee"], "department_id", departments, "department_id"
    )
    m["refs.department_head"] = _missing(
        f["dim_department"], "department_head_id", employees, "employee_id"
    )
    if "fact_document_activity" in f:
        activity, workflow = f["fact_document_activity"], f["fact_document_workflow"]
        m["refs.activity_document"] = activity.where(~F.col("document_known")).count()
        m["refs.activity_actor"] = activity.where(~F.col("actor_known")).count()
        m["refs.workflow_document"] = workflow.where(~F.col("document_known")).count()
        m["totals.workflow_attempts"] = total("workflow_summary", "workflow_attempts")
        m["totals.workflow_statuses"] = sum(
            total("workflow_summary", f"{s.lower()}_attempts")
            for s in gs.WORKFLOW_STATUSES
        )
        m["workflow.negative_elapsed"] = workflow.where(
            F.col("elapsed_seconds") < 0
        ).count()
    m["findings.rows"] = findings.count()
    m["findings.duplicates"] = _duplicates(findings, gs.FINDING_FIELDS)


def _collect(frame: Any, table: str) -> list[dict[str, Any]]:
    """Rows of a built table as parsed JSON (Spark) or as they are (Python)."""
    if isinstance(frame, list):
        return frame
    return silver_spark.rows_as_json(frame, gs.TABLES[table].names)


def parity_check(spark) -> list[str]:
    """Both engines on the synthetic probe state; an empty list means equal."""
    tables, findings, context = gs.probe_state()
    expected = gs.build(tables, findings, context)
    frames = {
        d: silver_spark._frame(spark, rows, ss.silver_columns(d))
        for d, rows in tables.items()
    }
    finding_frame = silver_spark._frame(
        spark, findings, [(n, "string") for n in gs.FINDING_FIELDS]
    )
    actual = build(spark, frames, finding_frame, context)
    problems = gs.compare_models(
        expected, {n: _collect(frame, n) for n, frame in actual.frames.items()}
    )
    for name in ("metrics", "rule_counts", "bounds"):
        a, e = getattr(actual, name), getattr(expected, name)
        if a != e:
            problems.append(f"{name}: spark {a}, reference {e}")
    return problems


# ---------------------------------------------------------------------------
# Storage: evidence reads, MERGE writes and the run log
# ---------------------------------------------------------------------------


class SparkGoldStore(reconcile_spark.SparkReconcileStore):
    """Read-only evidence for 05_gold, the Gold tables and the Gold run log.

    ``ensure_table`` is inherited from ``SparkQualityStore`` (T8 type map,
    which has ``double``); the evidence reads from T8 and T9.
    """

    def __init__(self, spark, params: gs.GoldParameters) -> None:
        super().__init__(spark, params.silver)
        self.gold = params

    def _namespace_rows(self, table: str, fields: tuple[str, ...]):
        if not self.exists(table):
            return None
        rows = (
            self.spark.table(table)
            .where(F.col("silver_namespace") == self.params.namespace)
            .select(*fields)
            .collect()
        )
        return [row.asDict() for row in rows]

    def stored_count(self, run_id: str) -> int:
        """Findings stored for one reconciliation attempt."""
        table = rs.results_table(self.params)
        return self.spark.table(table).where(F.col("run_id") == run_id).count()

    def evidence(self) -> gs.GoldEvidence:
        params = self.params
        schema: dict[str, list[str]] = {}
        for name in gs.silver_inputs(params.datasets):
            schema[name] = self.table_problems(
                params.silver_table(name), ss.expected_table_columns(name)
            )
        schema[rs.RESULTS_TABLE] = self.table_problems(
            rs.results_table(params), list(rs.RESULT_COLUMNS)
        )
        return gs.GoldEvidence(
            deliveries=self.saved_deliveries(params.batch_id),
            silver_events=self.silver_events(),
            quality_rows=self._namespace_rows(
                qs.quality_table(params), gs.QUALITY_FIELDS
            ),
            reconcile_rows=self._namespace_rows(
                rs.runs_table(params), gs.RECONCILE_FIELDS
            ),
            schema_problems=schema,
            stored_findings=self.stored_count,
        )

    def inputs(
        self, reconciliation_run_id: str
    ) -> tuple[dict[str, DataFrame], DataFrame]:
        """The Silver tables Gold reads and the selected attempt's findings."""
        params = self.params
        tables = {
            d: self.spark.table(params.silver_table(d))
            for d in gs.silver_inputs(params.datasets)
        }
        findings = (
            self.spark.table(rs.results_table(params))
            .where(F.col("run_id") == reconciliation_run_id)
            .select(*gs.FINDING_FIELDS)
        )
        return tables, findings

    # --- Gold tables ----------------------------------------------------------------

    def gold_run_ids(self) -> set[str]:
        if not self.exists(self.gold.runs_table):
            return set()
        rows = self.spark.table(self.gold.runs_table).select("run_id").distinct()
        return {row["run_id"] for row in rows.collect()}

    def gold_bindings(self) -> set[tuple[str, str]]:
        if not self.exists(self.gold.runs_table):
            return set()
        rows = (
            self.spark.table(self.gold.runs_table)
            .where(F.col("gold_namespace") == self.gold.gold_namespace)
            .select("silver_namespace", "profile")
            .distinct()
            .collect()
        )
        return {(row["silver_namespace"], row["profile"]) for row in rows}

    def ensure_tables(self, tables: tuple[str, ...]) -> None:
        for name in tables:
            self.ensure_table(self.gold.gold_table(name), list(gs.TABLES[name].columns))
        self.ensure_table(self.gold.runs_table, list(gs.RUN_COLUMNS))

    def _source(self, name: str, data: Any) -> DataFrame:
        if isinstance(data, list):
            columns = list(gs.TABLES[name].columns)
            return self.spark.createDataFrame(
                [tuple(row[n] for n, _ in columns) for row in data],
                struct_type(columns),
            )
        return data

    def scope(self, name: str, bounds: tuple[date, date] | None) -> str | None:
        """SQL condition on the rows one write owns (the stored-row check)."""
        table = gs.TABLES[name]
        if table.write == gs.DATED:
            return f"`reporting_date` = DATE'{self.gold.reporting_date.isoformat()}'"
        if table.write == gs.INSERT_ONLY and bounds is not None:
            first, last = (day.isoformat() for day in bounds)
            return f"`calendar_date` BETWEEN DATE'{first}' AND DATE'{last}'"
        return None

    def merge_statement(self, name: str, view: str) -> str:
        """The MERGE of one Gold table (keys compared NULL-safely).

        - UPSERT: new keys inserted; a stored row is updated only when a value
          changed, and then ``gold_run_id`` names this run. Nothing is deleted.
        - DATED: as UPSERT, plus rows of this reporting date whose group no
          longer exists are removed, so a changed or vanished group leaves no
          stale aggregate. Rows of other reporting dates are never touched.
        - INSERT_ONLY (dim_date): a stored calendar row never changes.
        """
        table = gs.TABLES[name]
        target = self.gold.gold_table(name)
        match = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in table.key)
        statement = f"MERGE INTO {target} AS t USING `{view}` AS s ON {match} "
        if table.write != gs.INSERT_ONLY:
            data = [
                n for n in table.names if n not in table.key and n != gs.RUN_ID_COLUMN
            ]
            changed = " OR ".join(f"NOT (t.`{c}` <=> s.`{c}`)" for c in data)
            updates = ", ".join(f"t.`{c}` = s.`{c}`" for c in [*data, gs.RUN_ID_COLUMN])
            statement += f"WHEN MATCHED AND ({changed}) THEN UPDATE SET {updates} "
        statement += "WHEN NOT MATCHED THEN INSERT *"
        if table.write == gs.DATED:
            statement += (
                " WHEN NOT MATCHED BY SOURCE AND t.`reporting_date` = "
                f"DATE'{self.gold.reporting_date.isoformat()}' THEN DELETE"
            )
        return statement

    def write(self, name: str, data: Any) -> dict[str, int | None]:
        """MERGE one built table; returns Delta's inserted, updated, deleted."""
        view = f"gold_{name}_{self.gold.run_id}"
        self._source(name, data).createOrReplaceTempView(view)
        try:
            result = self.spark.sql(self.merge_statement(name, view))
        finally:
            self.spark.catalog.dropTempView(view)
        return merge_counts(result)

    def stored_problems(
        self, name: str, expected: int, bounds: tuple[date, date] | None
    ) -> list[str]:
        """After the MERGE: rows in the write's scope and grain uniqueness."""
        frame = self.spark.table(self.gold.gold_table(name))
        condition = self.scope(name, bounds)
        if condition:
            frame = frame.where(condition)
        problems = []
        stored = frame.count()
        if stored != expected:
            problems.append(f"{name}: {stored} rows stored, {expected} expected")
        key = list(gs.TABLES[name].key)
        repeated = frame.groupBy(*key).count().where("count > 1").count()
        if repeated:
            problems.append(f"{name}: {repeated} repeated {key} values")
        return problems

    def record(self, rows: list[dict[str, Any]]) -> None:
        """Run log rows of this attempt (insert only)."""
        columns = list(gs.RUN_COLUMNS)
        frame = self.spark.createDataFrame(
            [tuple(row[n] for n, _ in columns) for row in rows], struct_type(columns)
        )
        view = f"gold_runs_{self.gold.run_id}"
        frame.createOrReplaceTempView(view)
        match = " AND ".join(f"t.`{k}` = s.`{k}`" for k in gs.RUN_KEY)
        try:
            self.spark.sql(
                f"MERGE INTO {self.gold.runs_table} AS t USING `{view}` AS s ON "
                f"{match} WHEN NOT MATCHED THEN INSERT *"
            )
        finally:
            self.spark.catalog.dropTempView(view)


def merge_counts(result: Any) -> dict[str, int | None]:
    """Delta's MERGE metrics (num_inserted_rows ...); None when not reported."""
    names = {"inserted": "num_inserted_rows", "updated": "num_updated_rows",
             "deleted": "num_deleted_rows"}  # fmt: skip
    try:
        row = result.first().asDict()
    except Exception:  # metrics are informational; the stored check is not
        return dict.fromkeys(names)
    return {
        k: (int(row[v]) if row.get(v) is not None else None) for k, v in names.items()
    }


def namespace_checks(spark, params: gs.GoldParameters) -> list[bs.Check]:
    """Catalog, the three Silver roles and the Gold schema. Nothing is created."""
    checks = silver_spark.namespace_checks(spark, params.silver)
    if any(c.status == gs.FAIL for c in checks):
        return checks
    rows = spark.sql(
        f"SHOW SCHEMAS IN {bs.quote_name(params.silver.catalog)}"
    ).collect()
    name = params.gold_schema
    if name in {row[0] for row in rows}:
        checks.append(
            bs.Check("schema.gold", gs.PASS, f"{params.silver.catalog}.{name}")
        )
    else:
        checks.append(
            bs.Check(
                "schema.gold",
                gs.FAIL,
                f"{params.silver.catalog}.{name} not found or not visible; create it "
                "(runbook section 9) or map the role to an authorized schema",
            )
        )
    return checks


def run_preflight(spark, raw: dict[str, str], new_run_id):
    return gs.run_preflight(
        raw,
        spark_available=spark is not None,
        new_run_id=new_run_id,
        namespace_checks=lambda params: namespace_checks(spark, params),
        store_factory=lambda params: SparkGoldStore(spark, params),
    )
