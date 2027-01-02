# Databricks notebook source
# MAGIC %md
# MAGIC # 03_quality: data quality checks and the quality gate (T8)
# MAGIC
# MAGIC Evaluates the Silver state that `02_silver` produced for one batch:
# MAGIC uniqueness, required values, types and allowed values, ranges,
# MAGIC references, ownership, versions, row accounting, quarantine accounting,
# MAGIC the 5 % rejection threshold, empty snapshots and owner completeness
# MAGIC (architecture sections 16 and 19). Results go to
# MAGIC `<audit>.data_quality_results`, one row per attempt, dataset and rule.
# MAGIC
# MAGIC **Safety**
# MAGIC
# MAGIC - Bronze, Silver, the quarantine and the run logs are only read.
# MAGIC - The namespace's latest Silver run must be a `COMPLETED` run of this
# MAGIC   batch; its events give the counts, so earlier attempts are never summed.
# MAGIC - An engine self-check compares the Spark measurements with the
# MAGIC   pure-Python reference on a synthetic probe state before any write.
# MAGIC - Results are inserted with `MERGE` (insert only); earlier attempts stay.
# MAGIC - If a `BLOCKING` rule fails, or lacks evidence, the gate fails and the
# MAGIC   notebook raises after recording the results, so no dependent step runs.
# MAGIC   `WARNING` findings are recorded for review and never block.
# MAGIC
# MAGIC **Widgets** (the same names and values as `02_silver`; `run_id` may stay
# MAGIC empty and a new one is generated)
# MAGIC
# MAGIC | Widget | demo-live-001 | small-faulty-live-001 |
# MAGIC |---|---|---|
# MAGIC | `catalog` | `workspace` | `workspace` |
# MAGIC | `schema_mapping` | see below | see below |
# MAGIC | `profile` | `demo` | `small` |
# MAGIC | `batch_id` | `demo-live-001` | `small-faulty-live-001` |
# MAGIC | `reporting_date` | `2026-12-30` | `2026-12-30` |
# MAGIC | `table_prefix` | empty | empty |
# MAGIC | `run_id` | empty | empty |
# MAGIC
# MAGIC - demo: `{"bronze":"bronze","silver":"silver","audit":"audit"}`
# MAGIC - small faulty: `{"bronze":"bronze","silver":"silver_small","audit":"audit"}`
# MAGIC
# MAGIC Import this notebook into the same workspace folder as
# MAGIC `bronze_support.py`, `silver_support.py`, `silver_spark.py`,
# MAGIC `quality_support.py` and `quality_spark.py` (Python workspace files).
# MAGIC See docs/runbook.md section 7.

# COMMAND ----------

import uuid
from datetime import UTC, datetime

import bronze_support as bs
import quality_spark
import quality_support as qs
import silver_support as ss

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

spark = globals().get("spark")
dbutils = globals().get("dbutils")
if dbutils is None:
    raise qs.QualityError("dbutils is unavailable: run this notebook in Databricks")
if spark is not None:
    spark.conf.set("spark.sql.session.timeZone", ss.UTC_ZONE)

for name in ss.PARAMETER_NAMES:
    dbutils.widgets.text(name, "", name)
parameters = {name: dbutils.widgets.get(name) for name in ss.PARAMETER_NAMES}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Preflight (nothing is written)
# MAGIC
# MAGIC Stops only for problems that make recording results impossible or
# MAGIC wrong: invalid widgets, missing schemas, an incompatible audit table, a
# MAGIC reused `run_id` or a batch delivered under another profile. Missing
# MAGIC Bronze or Silver evidence is recorded as a blocking result instead.

# COMMAND ----------

params, report = quality_spark.run_preflight(
    spark, parameters, lambda: uuid.uuid4().hex
)
print(bs.format_rows(report.rows()))
failures = report.failures()
if failures or params is None:
    raise qs.QualityError(
        f"Quality preflight FAILED with {len(failures)} failing check(s): "
        + "; ".join(f"{c.dataset} {c.name}: {c.detail}" for c in failures)
    )
print(f"Preflight PASSED for batch {params.batch_id}, run {params.run_id}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Engine self-check (synthetic probe state, in memory)

# COMMAND ----------

parity = quality_spark.parity_check(spark)
if parity:
    raise qs.QualityError("Engine self-check FAILED: " + "; ".join(parity))
print("Engine self-check PASSED: Spark matches the reference on the probe state.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gather evidence, measure Silver and evaluate every rule

# COMMAND ----------

store = quality_spark.SparkQualityStore(spark, params)
evidence, frames, quarantine = store.evidence()
evidence.state = quality_spark.measure_state(frames, quarantine, params.batch_id)
result = qs.evaluate(params, evidence, datetime.now(UTC))
print(bs.format_rows(result.summary_rows()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Record the results (insert only)
# MAGIC
# MAGIC One `MERGE` into one table: the attempt's rows appear together. Nothing
# MAGIC else is written, and earlier attempts are never changed.

# COMMAND ----------

store.write_results(result.rows)
stored = store.written_rows()
if stored != len(result.rows):
    raise qs.QualityError(
        f"{stored} result rows stored for run {params.run_id}, "
        f"{len(result.rows)} expected"
    )
print(f"{stored} results recorded in {qs.quality_table(params)}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quality gate
# MAGIC
# MAGIC A failed gate raises here, so a job or a person running the next
# MAGIC notebook stops. Warnings are listed for review and do not block.

# COMMAND ----------

print(
    f"batch {params.batch_id}, quality run {params.run_id}, Silver run "
    f"{result.silver_run_id}, namespace {params.namespace}"
)
warnings = result.warnings()
print(f"{len(warnings)} warning(s) for review:")
print(
    bs.format_rows(
        [
            {k: w[k] for k in ("dataset", "rule_code", "failed", "sample_keys")}
            for w in warnings
        ]
    )
)
if not result.passed:
    blocking = result.blocking_failures()
    raise qs.QualityGateFailed(
        f"Quality gate FAILED for batch {params.batch_id}: "
        + "; ".join(
            f"{r['dataset']}.{r['rule_code']} {r['status']}: {r['detail']}"
            for r in blocking[:10]
        )
    )
print(f"Quality gate PASSED for batch {params.batch_id}.")
