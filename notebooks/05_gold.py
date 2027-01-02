# Databricks notebook source
# MAGIC %md
# MAGIC # 05_gold: dimensional model and business reports (T10)
# MAGIC
# MAGIC Builds the Gold dimensions, facts and the six section 6 summaries from the
# MAGIC Silver state of one batch, for one reporting date (architecture sections
# MAGIC 6, 16 and 21). Reports are for human review; no source system, Bronze,
# MAGIC Silver or T8/T9 audit table is changed.
# MAGIC
# MAGIC **Safety**
# MAGIC
# MAGIC - Preconditions (blocking): the namespace's latest Silver run is a
# MAGIC   `COMPLETED` run of this batch; the latest quality attempt passed its
# MAGIC   gate for exactly that Silver run; the latest reconciliation attempt
# MAGIC   `COMPLETED` for that Silver run and quality attempt, with all its
# MAGIC   findings stored; every current Silver row belongs to this batch. No
# MAGIC   older attempt is used instead of a newer failed or unfinished one, and
# MAGIC   warnings do not block. If one fails, the attempt is recorded as
# MAGIC   `BLOCKED`, nothing is written to Gold, and the notebook raises.
# MAGIC - The model is validated before writing: grain uniqueness, summary
# MAGIC   totals, workflow totals, reconciliation totals and row accounting.
# MAGIC - An engine self-check compares the Spark engine with the pure-Python
# MAGIC   reference on a synthetic probe state before any write.
# MAGIC - Writes are `MERGE` statements: dimensions and the activity and workflow
# MAGIC   facts by business key; the snapshot and summaries by reporting date and
# MAGIC   group, replacing only this reporting date's groups; `dim_date` insert
# MAGIC   only. Other reporting dates are never touched. An identical replay
# MAGIC   changes no row.
# MAGIC
# MAGIC **Widgets** (the `02_silver` to `04_reconcile` names; `schema_mapping`
# MAGIC also maps `gold`; `run_id` may stay empty and a new one is generated)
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
# MAGIC - demo:
# MAGIC   `{"bronze":"bronze","silver":"silver","audit":"audit","gold":"gold"}`
# MAGIC - small faulty: `{"bronze":"bronze","silver":"silver_small",`
# MAGIC   `"audit":"audit","gold":"gold_small"}` (one line in the widget)
# MAGIC
# MAGIC Import this notebook into the same workspace folder as
# MAGIC `bronze_support.py`, `silver_support.py`, `silver_spark.py`,
# MAGIC `quality_support.py`, `quality_spark.py`, `reconcile_support.py`,
# MAGIC `reconcile_spark.py`, `gold_support.py` and `gold_spark.py` (Python
# MAGIC workspace files). See docs/runbook.md section 9.

# COMMAND ----------

import uuid
from datetime import UTC, datetime

import bronze_support as bs
import gold_spark
import gold_support as gs
import silver_spark
import silver_support as ss

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

spark = globals().get("spark")
dbutils = globals().get("dbutils")
if dbutils is None:
    raise gs.GoldError("dbutils is unavailable: run this notebook in Databricks")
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
# MAGIC wrong: invalid widgets, a missing Gold schema, incompatible tables, a
# MAGIC reused `run_id`, a Gold namespace that already reports another Silver
# MAGIC namespace, or a batch delivered under another profile. Missing upstream
# MAGIC evidence is recorded as a `BLOCKED` attempt instead.

# COMMAND ----------

params, report = gold_spark.run_preflight(spark, parameters, lambda: uuid.uuid4().hex)
print(bs.format_rows(report.rows()))
failures = report.failures()
if failures or params is None:
    raise gs.GoldError(
        f"Gold preflight FAILED with {len(failures)} failing check(s): "
        + "; ".join(f"{c.dataset} {c.name}: {c.detail}" for c in failures)
    )
print(f"Preflight PASSED for batch {params.batch_id}, run {params.run_id}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Engine self-check (synthetic probe state, in memory)

# COMMAND ----------

parity = gold_spark.parity_check(spark)
if parity:
    raise gs.GoldError("Engine self-check FAILED: " + "; ".join(parity))
print("Engine self-check PASSED: Spark matches the reference on the probe state.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Upstream evidence, model and validation
# MAGIC
# MAGIC The Silver run, quality gate and reconciliation attempt are checked
# MAGIC first. Silver rows are read and the model is built only when they pass.

# COMMAND ----------

store = gold_spark.SparkGoldStore(spark, params)
evidence = store.evidence()
upstream = gs.check_upstream(params, evidence)
model = None
if upstream.ok:
    context = gs.context(params, upstream, evidence.quality_rows)
    tables, findings = store.inputs(upstream.reconciliation.run_id)
    model = gold_spark.build(spark, tables, findings, context)
result = gs.evaluate(params, upstream, model, datetime.now(UTC))
print(bs.format_rows(result.summary_rows()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write the Gold tables
# MAGIC
# MAGIC Order: missing tables, a `STARTED` event, one `MERGE` per table followed
# MAGIC by a stored-row check (row count in the write's scope, grain
# MAGIC uniqueness) and its `WRITTEN` event, then the rule outcomes and
# MAGIC `COMPLETED`. A blocked attempt records `STARTED`, its outcomes and
# MAGIC `BLOCKED`, and writes no Gold row. A failed write records `FAILED`;
# MAGIC tables are not written atomically together, so rerun after fixing (an
# MAGIC identical rerun converges to the same state).

# COMMAND ----------

written = tuple(t for t in gs.TABLES if model is not None and t in model.frames)
store.ensure_tables(written)
store.record([result.event(gs.STARTED, result.event_utc)])
if result.status == gs.BLOCKED:
    store.record(
        result.rule_rows + [result.event(gs.BLOCKED, datetime.now(UTC), result.detail)]
    )
    raise gs.GoldBlocked(
        f"Gold BLOCKED for batch {params.batch_id}: "
        + "; ".join(
            f"{r['item']} {r['status']}: {r['detail']}" for r in result.blocking()
        )
    )
try:
    outputs = []
    for table in written:
        changes = store.write(table, model.frames[table])
        expected = model.metrics[f"rows.{table}"]
        problems = store.stored_problems(table, expected, model.bounds)
        if problems:
            raise gs.GoldError("; ".join(problems))
        row = result.output(table, expected, changes, datetime.now(UTC))
        store.record([row])
        outputs.append(row)
    done = result.event(gs.COMPLETED, datetime.now(UTC), result.detail)
    store.record(result.rule_rows + [done])
except Exception as error:
    store.record(
        [result.event(gs.FAILED, datetime.now(UTC), silver_spark.short_error(error))]
    )
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC Row counts are the rows of this reporting date (snapshot and
# MAGIC summaries) or of the whole table (dimensions and the activity and
# MAGIC workflow facts). `inserted`, `updated` and `deleted` are Delta's MERGE
# MAGIC metrics: all zero on an identical replay.

# COMMAND ----------

print(
    f"batch {params.batch_id}, Gold run {params.run_id}, Silver run "
    f"{result.base['silver_run_id']}, quality run {result.base['quality_run_id']}, "
    f"reconciliation run {result.base['reconciliation_run_id']}, Gold namespace "
    f"{params.gold_namespace}"
)
print(f"COMPLETED: {result.detail}.")
print(
    bs.format_rows(
        [
            {k: r[k] for k in ("item", "rows", "inserted", "updated", "deleted")}
            for r in outputs
        ]
    )
)
