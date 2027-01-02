"""Spark and Delta side of the quality notebook (Databricks only, T8).

A plain Python module imported by ``03_quality.py``. It receives the
notebook's existing ``spark`` session and never creates one.

- ``measure_state`` computes, with DataFrame aggregations, the same counts as
  ``quality_support.measure_state``: rows evaluated, rows failed and up to
  five sample keys per rule. No Python UDF or ``toPandas`` is used; only
  aggregates and the few sample keys are collected to the driver.
- ``parity_check`` runs both engines on the synthetic probe state before
  anything is written and reports any difference.
- ``SparkQualityStore`` reads the delivery log, the Silver run log, the
  Bronze counts, the Silver tables and the quarantine (all read only), and
  writes the results to ``<audit>.data_quality_results`` with an insert-only
  ``MERGE`` keyed by run, dataset and rule.

PySpark is not installed locally, so this module is not covered by pytest.
"""

from __future__ import annotations

from typing import Any

import bronze_support as bs
import quality_support as qs
import silver_spark
import silver_support as ss
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

SPARK_TYPES = {**silver_spark.SPARK_TYPES, "double": T.DoubleType()}


def struct_type(columns: list[tuple[str, str]]) -> T.StructType:
    return T.StructType(
        [T.StructField(name, SPARK_TYPES[kind], True) for name, kind in columns]
    )


def _key_text(names: list[str]) -> Column:
    """Same text as quality_support.key_text: values joined by '|', NULL as ''."""
    return F.concat_ws(
        "|", *[F.coalesce(F.col(n).cast("string"), F.lit("")) for n in names]
    )


def _any(conditions: list[Column]) -> Column:
    if not conditions:
        return F.lit(False)
    return silver_spark._any([F.coalesce(c, F.lit(False)) for c in conditions])


def _count(condition: Column) -> Column:
    """Rows where the condition is true (NULL counts as false)."""
    return F.count(F.when(F.coalesce(condition, F.lit(False)), F.lit(1)))


def _samples(frame: DataFrame, flag: str, names: list[str]) -> tuple[str, ...]:
    rows = (
        frame.where(F.col(flag))
        .select(_key_text(names).alias("_k"))
        .orderBy("_k")
        .limit(qs.SAMPLE_LIMIT)
        .collect()
    )
    return tuple(row["_k"] for row in rows)


def _group_measure(frame: DataFrame, names: list[str], secondary: bool) -> qs.Measure:
    """Rows sharing a key (primary: or with a NULL in it), as in the reference."""
    total = frame.count()
    source = frame
    if secondary:
        source = frame.where(silver_spark._all([F.col(n).isNotNull() for n in names]))
    groups = source.groupBy(*names).count()
    bad = F.col("count") > 1
    if not secondary:
        bad = bad | _any([F.col(n).isNull() for n in names])
    failing = groups.where(bad)
    failed = failing.agg(F.coalesce(F.sum("count"), F.lit(0)).alias("n")).first()["n"]
    keys = ()
    if failed:
        rows = (
            failing.select(_key_text(names).alias("_k"))
            .orderBy("_k")
            .limit(qs.SAMPLE_LIMIT)
            .collect()
        )
        keys = tuple(row["_k"] for row in rows)
    return qs.Measure(total, int(failed), keys)


def _range_fails(dataset: str) -> list[Column]:
    """silver_support.rule_fails as column expressions (NULL never fails)."""
    types = dict(ss.business_columns(dataset))
    conditions = []
    for rule in ss.DATASETS[dataset].rules:
        value = F.col(rule.field)
        if rule.kind == "positive":
            conditions.append(value <= 0)
        elif rule.kind == "nonnegative":
            conditions.append(value < 0)
        else:
            other = F.col(rule.other or "")
            if types[rule.other or ""] == "timestamp":
                other = F.to_date(other)  # UTC date: the session zone is UTC
            conditions.append(value < other)
    return conditions


def _found(frame: DataFrame, parent: DataFrame, ref: qs.Reference, flag: str):
    return silver_spark._found(
        frame, parent, list(zip(ref.columns, ref.parent_columns, strict=True)), flag
    )


def measure_state(
    tables: dict[str, DataFrame], quarantine: DataFrame | None, batch_id: str
) -> qs.StateFacts:
    """Spark engine: the counts of quality_support.measure_state."""
    facts = qs.StateFacts()
    for dataset, frame in tables.items():
        spec = ss.DATASETS[dataset]
        key = list(spec.key)
        flags: dict[str, Column] = {}
        work = frame

        required = qs.required_columns(dataset)
        flags["REQUIRED_FIELDS"] = _any([F.col(c).isNull() for c in required])
        allowed = qs.allowed_columns(dataset)
        if allowed:
            flags["ALLOWED_VALUES"] = _any(
                [
                    F.col(c).isNotNull() & ~F.col(c).isin(*values)
                    for c, values in allowed.items()
                ]
            )
        if spec.rules:
            flags["VALID_RANGES"] = _any(_range_fails(dataset))
        references = qs.REFERENCES.get(dataset, ())
        if references and all(ref.parent in tables for ref in references):
            broken = []
            for i, ref in enumerate(references):
                name = f"_ref{i}"
                work = _found(work, tables[ref.parent], ref, name)
                present = silver_spark._all([F.col(c).isNotNull() for c in ref.columns])
                broken.append(present & ~F.col(name))
            flags["REFERENTIAL_INTEGRITY"] = _any(broken)
        if dataset == "documents":
            for rule, value in (
                ("OWNER_MISSING", ss.MISSING_OWNER),
                ("OWNER_INVALID", ss.INVALID_OWNER),
                ("OWNER_INACTIVE", ss.INACTIVE_OWNER),
            ):
                flags[rule] = F.coalesce(F.col("owner_flag") == value, F.lit(False))
            flags["OWNER_COMPLETENESS"] = F.coalesce(
                F.col("owner_flag").isin(ss.MISSING_OWNER, ss.INVALID_OWNER),
                F.lit(False),
            )
            if "employees" in tables:
                # One row per employee ID (as the reference), so a repeated
                # key cannot multiply documents; PRIMARY_KEY_UNIQUE blocks it.
                owners = (
                    tables["employees"]
                    .groupBy("employee_id")
                    .agg(F.min("employment_status").alias("_owner_status"))
                    .withColumnRenamed("employee_id", "_owner_id")
                )
                work = work.join(
                    owners, F.col("owner_id") == F.col("_owner_id"), "left"
                )
                expected = (
                    F.when(F.col("owner_id").isNull(), F.lit(ss.MISSING_OWNER))
                    .when(F.col("_owner_id").isNull(), F.lit(ss.INVALID_OWNER))
                    .when(
                        F.col("_owner_status").isin(*ss.INACTIVE_EMPLOYMENT_STATUSES),
                        F.lit(ss.INACTIVE_OWNER),
                    )
                    .otherwise(F.lit(ss.VALID))
                )
                flags["OWNER_FLAG_CONSISTENCY"] = ~F.col("owner_flag").eqNullSafe(
                    expected
                )
        if dataset == "document_versions":
            work = work.withColumn("_previous", F.col("version_number") - 1)
            work = silver_spark._found(
                work,
                frame,
                [("document_id", "document_id"), ("_previous", "version_number")],
                "_has_previous",
            )
            flags["VERSION_GAPS"] = F.coalesce(
                (F.col("version_number") > 1) & ~F.col("_has_previous"), F.lit(False)
            )
            newest = F.max("version_number").over(Window.partitionBy("document_id"))
            is_newest = F.coalesce(
                F.col("document_id").isNotNull() & (F.col("version_number") == newest),
                F.lit(False),
            )
            flags["LATEST_VERSION_FLAG"] = ~F.col("is_latest_version").eqNullSafe(
                is_newest
            )

        work = work.select(*key, *[flag.alias(f"_{r}") for r, flag in flags.items()])
        totals = work.agg(
            F.count(F.lit(1)).alias("_rows"),
            *[_count(F.col(f"_{r}")).alias(r) for r in flags],
        ).first()
        rows = int(totals["_rows"])
        facts.rows[dataset] = rows
        for rule in flags:
            failed = int(totals[rule])
            keys = _samples(work, f"_{rule}", key) if failed else ()
            facts.measures[dataset, rule] = qs.Measure(rows, failed, keys)
        facts.measures[dataset, "PRIMARY_KEY_UNIQUE"] = _group_measure(
            frame, key, secondary=False
        )
        if spec.unique:
            facts.measures[dataset, "BUSINESS_KEY_UNIQUE"] = _group_measure(
                frame, list(spec.unique[0]), secondary=True
            )

    if quarantine is not None:
        facts.quarantine.update(quarantine_facts(quarantine, batch_id, list(tables)))
    return facts


def quarantine_facts(
    quarantine: DataFrame, batch_id: str, datasets: list[str]
) -> dict[str, qs.QuarantineFacts]:
    codes = F.coalesce(F.col("reason_codes"), F.array().cast("array<string>"))
    known = F.array(*[F.lit(c) for c in qs.KNOWN_REASONS])
    incomplete = (
        (F.size(codes) == 0)
        | (F.size(F.array_except(codes, known)) > 0)
        | F.col("original_payload").isNull()
        | (F.col("original_payload") == "")
    )
    # Sample text as quality_support.quarantine_sample: the business key, or
    # the source row position when the ID is missing.
    sample = F.coalesce(
        F.col("business_key"),
        F.concat(
            F.lit("row "),
            F.coalesce(F.col("source_row_position").cast("string"), F.lit("None")),
        ),
    )
    groups = []
    for rule, members in qs.QUARANTINE_GROUPS.items():
        hit = F.coalesce(
            F.arrays_overlap(codes, F.array(*[F.lit(c) for c in members])),
            F.lit(False),
        )
        groups.append(_count(hit).alias(rule))
        groups.append(
            F.slice(
                F.array_sort(F.collect_list(F.when(hit, sample))), 1, qs.SAMPLE_LIMIT
            ).alias(f"{rule}_samples")
        )
    rows = (
        quarantine.where(F.col("batch_id") == batch_id)
        .groupBy("dataset")
        .agg(
            F.count(F.lit(1)).alias("_rows"),
            _count(incomplete).alias("_incomplete"),
            *groups,
        )
        .collect()
    )
    found = {
        row["dataset"]: qs.QuarantineFacts(
            rows=int(row["_rows"]),
            incomplete=int(row["_incomplete"]),
            groups=tuple(
                (rule, int(row[rule]), tuple(row[f"{rule}_samples"]))
                for rule in qs.QUARANTINE_GROUPS
            ),
        )
        for row in rows
    }
    return {d: found.get(d, qs.QuarantineFacts()) for d in datasets}


def parity_check(spark) -> list[str]:
    """Both engines on the synthetic probe state; an empty list means equal."""
    tables, quarantine = qs.probe_state()
    expected = qs.measure_state(tables, quarantine, ss.PROBE_BATCH)
    frames = {
        d: silver_spark._frame(spark, rows, ss.silver_columns(d))
        for d, rows in tables.items()
    }
    q_frame = silver_spark._frame(spark, quarantine, list(ss.QUARANTINE_COLUMNS))
    actual = measure_state(frames, q_frame, ss.PROBE_BATCH)
    problems = []
    if actual.rows != expected.rows:
        problems.append(f"rows: spark {actual.rows}, reference {expected.rows}")
    for key in sorted(set(actual.measures) | set(expected.measures)):
        a, e = actual.measures.get(key), expected.measures.get(key)
        if a != e:
            problems.append(f"{key}: spark {a}, reference {e}")
    for dataset in sorted(set(actual.quarantine) | set(expected.quarantine)):
        a, e = actual.quarantine.get(dataset), expected.quarantine.get(dataset)
        if a != e:
            problems.append(f"quarantine {dataset}: spark {a}, reference {e}")
    return problems


class SparkQualityStore(silver_spark.SparkSilverStore):
    """Read-only evidence for 03_quality, and the quality results table."""

    def silver_events(self) -> list[dict[str, Any]]:
        """silver_runs rows of this namespace (a few rows per run)."""
        if not self.exists(self.params.run_table):
            return []
        table = self.spark.table(self.params.run_table)
        return [
            row.asDict()
            for row in table.where(
                F.col("silver_namespace") == self.params.namespace
            ).collect()
        ]

    def saved_deliveries(self, batch_id: str) -> list[dict[str, Any]]:
        if not self.exists(self.params.delivery_table):
            return []
        return super().saved_deliveries(batch_id)

    def bronze_rows(self, dataset: str, source_file: str) -> int | None:
        if not self.exists(self.params.bronze_table(dataset)):
            return None
        return self.bronze(dataset, self.params.batch_id, source_file).count()

    def ensure_table(self, table: str, columns: list[tuple[str, str]]) -> None:
        """Create a missing table with this module's type map.

        The inherited T7 method builds its schema with ``silver_spark``'s type
        map, which has no ``double``; ``data_quality_results`` needs it for
        ``measured_value`` and ``threshold`` (live failure: ``KeyError:
        'double'``). Same default writer mode as T6 and T7: create if missing,
        never overwrite.
        """
        if not self.exists(table):
            self.spark.createDataFrame([], struct_type(columns)).write.format(
                "delta"
            ).saveAsTable(table)

    def quality_run_ids(self) -> set[str]:
        table = qs.quality_table(self.params)
        if not self.exists(table):
            return set()
        rows = self.spark.table(table).select("run_id").distinct().collect()
        return {row["run_id"] for row in rows}

    def evidence(self) -> tuple[qs.QualityEvidence, dict[str, DataFrame], Any]:
        """Evidence for quality_support.evaluate, plus the frames measured."""
        params = self.params
        deliveries = self.saved_deliveries(params.batch_id)
        bronze_rows = {}
        for dataset in params.datasets:
            files = {d["source_file"] for d in deliveries if d["dataset"] == dataset}
            source_file = next(iter(files)) if len(files) == 1 else None
            bronze_rows[dataset] = (
                self.bronze_rows(dataset, source_file) if source_file else None
            )
        schema: dict[str, list[str]] = {}
        for name in (*params.datasets, ss.QUARANTINE_TABLE):
            schema[name] = self.table_problems(
                params.silver_table(name), ss.expected_table_columns(name)
            )
        frames = {
            d: self.spark.table(params.silver_table(d))
            for d in params.datasets
            if not schema[d]
        }
        quarantine = (
            None
            if schema[ss.QUARANTINE_TABLE]
            else self.spark.table(params.silver_table(ss.QUARANTINE_TABLE))
        )
        evidence = qs.QualityEvidence(
            deliveries=deliveries,
            bronze_rows=bronze_rows,
            silver_events=self.silver_events(),
            schema_problems=schema,
        )
        return evidence, frames, quarantine

    def write_results(self, rows: list[dict[str, Any]]) -> None:
        """Insert this attempt's results; a row already stored is left as it is."""
        table = qs.quality_table(self.params)
        columns = list(qs.QUALITY_COLUMNS)
        self.ensure_table(table, columns)
        frame = self.spark.createDataFrame(
            [tuple(row[n] for n, _ in columns) for row in rows], struct_type(columns)
        )
        view = f"quality_results_{self.params.run_id}"
        frame.createOrReplaceTempView(view)
        match = " AND ".join(f"t.`{k}` = s.`{k}`" for k in qs.QUALITY_KEY)
        try:
            self.spark.sql(
                f"MERGE INTO {table} AS t USING `{view}` AS s ON {match} "
                "WHEN NOT MATCHED THEN INSERT *"
            )
        finally:
            self.spark.catalog.dropTempView(view)

    def written_rows(self) -> int:
        table = qs.quality_table(self.params)
        return (
            self.spark.table(table).where(F.col("run_id") == self.params.run_id).count()
        )


def namespace_checks(spark, params: ss.SilverParameters) -> list[bs.Check]:
    return silver_spark.namespace_checks(spark, params)


def run_preflight(spark, raw: dict[str, str], new_run_id):
    return qs.run_preflight(
        raw,
        spark_available=spark is not None,
        new_run_id=new_run_id,
        namespace_checks=lambda params: namespace_checks(spark, params),
        store_factory=lambda params: SparkQualityStore(spark, params),
    )
