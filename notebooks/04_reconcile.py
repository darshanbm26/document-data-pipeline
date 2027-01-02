# Databricks notebook source
# MAGIC %md
# MAGIC # 04_reconcile: cross-system reconciliation (T9)
# MAGIC
# MAGIC Compares DMS documents with RMS records, DMS current versions with the
# MAGIC version history, and WMS decisions with their submissions, for the
# MAGIC Silver state of one batch (architecture sections 5, 16 and 20). Issues
# MAGIC are reported for human review; no source system or Silver business
# MAGIC table is changed.
# MAGIC
# MAGIC **Safety**
# MAGIC
# MAGIC - Bronze, Silver, the quarantine, the Silver run log and the T8 quality
# MAGIC   results are only read.
# MAGIC - Preconditions (blocking): the namespace's latest Silver run is a
# MAGIC   `COMPLETED` run of this batch; the latest quality attempt passed its
# MAGIC   gate for exactly that Silver run, batch, profile and reporting date (no
# MAGIC   fallback to an older attempt; warnings do not block); the compared
# MAGIC   deliveries are one complete, aligned snapshot; one current record per
# MAGIC   `document_id` on each side. If one fails, the attempt is recorded as
# MAGIC   `BLOCKED`, no finding is written, and the notebook raises.
# MAGIC - An engine self-check compares the Spark engine with the pure-Python
# MAGIC   reference on a synthetic probe state before any write.
# MAGIC - Findings go to `<silver>.reconciliation_results` and the attempt's run
# MAGIC   log to `<audit>.reconciliation_runs`, both with insert-only `MERGE`;
# MAGIC   earlier attempts stay unchanged.
# MAGIC
# MAGIC **Widgets** (the same names and values as `02_silver` and `03_quality`;
# MAGIC `run_id` may stay empty and a new one is generated)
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
# MAGIC `quality_support.py`, `quality_spark.py`, `reconcile_support.py` and
# MAGIC `reconcile_spark.py` (Python workspace files). See docs/runbook.md
# MAGIC section 8.

# COMMAND ----------

import uuid
from datetime import UTC, datetime

import bronze_support as bs
import reconcile_spark
import reconcile_support as rs
import silver_spark
import silver_support as ss

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

spark = globals().get("spark")
dbutils = globals().get("dbutils")
if dbutils is None:
    raise rs.ReconcileError("dbutils is unavailable: run this notebook in Databricks")
if spark is not None:
    spark.conf.set("spark.sql.session.timeZone", ss.UTC_ZONE)

for name in ss.PARAMETER_NAMES:
    dbutils.widgets.text(name, "", name)
parameters = {name: dbutils.widgets.get(name) for name in ss.PARAMETER_NAMES}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Preflight (nothing is written)
# MAGIC
# MAGIC Stops only for problems that make recording an attempt impossible or
# MAGIC wrong: invalid widgets, missing schemas, incompatible tables, a reused
# MAGIC `run_id` or a batch delivered under another profile. Missing Silver or
# MAGIC quality evidence is recorded as a `BLOCKED` attempt instead.

# COMMAND ----------

params, report = reconcile_spark.run_preflight(
    spark, parameters, lambda: uuid.uuid4().hex
)
print(bs.format_rows(report.rows()))
failures = report.failures()
if failures or params is None:
    raise rs.ReconcileError(
        f"Reconciliation preflight FAILED with {len(failures)} failing check(s): "
        + "; ".join(f"{c.dataset} {c.name}: {c.detail}" for c in failures)
    )
print(f"Preflight PASSED for batch {params.batch_id}, run {params.run_id}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Engine self-check (synthetic probe state, in memory)

# COMMAND ----------

parity = reconcile_spark.parity_check(spark)
if parity:
    raise rs.ReconcileError("Engine self-check FAILED: " + "; ".join(parity))
print("Engine self-check PASSED: Spark matches the reference on the probe state.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Upstream evidence, snapshot alignment and reconciliation
# MAGIC
# MAGIC The Silver run, the quality gate and the deliveries are checked first.
# MAGIC Silver rows are read and compared only when they pass; delayed or
# MAGIC misaligned snapshots are reported before any conflict is judged.

# COMMAND ----------

store = reconcile_spark.SparkReconcileStore(spark, params)
upstream = rs.check_upstream(params, store.evidence())
facts = None
if upstream.ok:
    tables, quarantine = store.frames()
    facts = reconcile_spark.measure(tables, quarantine, params.batch_id)
result = rs.evaluate(params, upstream, facts, datetime.now(UTC))
print(bs.format_rows(result.summary_rows()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Record the attempt (insert only)
# MAGIC
# MAGIC Order: missing tables, a `STARTED` event, the findings (one `MERGE`),
# MAGIC a stored-row check, then the rule outcomes and `COMPLETED`. A blocked
# MAGIC attempt records `STARTED`, its rule outcomes and `BLOCKED`, and no
# MAGIC findings. A failed write records `FAILED`. Readers use only attempts
# MAGIC with a `COMPLETED` event.

# COMMAND ----------

store.ensure_tables()
store.record([result.event(rs.STARTED, result.detected_utc)])
if result.status == rs.BLOCKED:
    store.record(
        result.rule_rows + [result.event(rs.BLOCKED, datetime.now(UTC), result.detail)]
    )
    raise rs.ReconciliationBlocked(
        f"Reconciliation BLOCKED for batch {params.batch_id}: "
        + "; ".join(
            f"{r['rule_code']} {r['status']}: {r['detail']}" for r in result.blocking()
        )
    )
try:
    store.write_findings(result.findings)
    stored = store.stored_findings()
    if stored != len(result.findings):
        raise rs.ReconcileError(
            f"{stored} findings stored for run {params.run_id}, "
            f"{len(result.findings)} expected"
        )
    store.record(
        result.rule_rows
        + [result.event(rs.COMPLETED, datetime.now(UTC), result.detail)]
    )
except Exception as error:
    store.record(
        [result.event(rs.FAILED, datetime.now(UTC), silver_spark.short_error(error))]
    )
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC One row per document and rule; a document can have several rules.
# MAGIC Zero findings in a `COMPLETED` attempt means the systems agree.

# COMMAND ----------

print(
    f"batch {params.batch_id}, reconciliation run {params.run_id}, Silver run "
    f"{result.base['silver_run_id']}, quality run {result.base['quality_run_id']}, "
    f"namespace {params.namespace}"
)
print(f"COMPLETED: {result.detail}; stored in {rs.results_table(params)}.")
print(bs.format_rows(result.finding_rows()))
