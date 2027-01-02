# Databricks notebook source
# MAGIC %md
# MAGIC # 02_silver: clean, validate and resolve current rows (T7)
# MAGIC
# MAGIC Reads one completed Bronze batch and maintains the Silver tables of one
# MAGIC scenario: `departments`, `employees`, `documents` (demo and full) and
# MAGIC `document_versions`, `records`, `document_activities` (full only), plus
# MAGIC `quarantine_records`. Accounting goes to `<audit>.silver_runs`.
# MAGIC
# MAGIC **Safety**
# MAGIC
# MAGIC - Preflight checks the Bronze tables, the completed deliveries of this
# MAGIC   batch, the Bronze row counts and positions, the Silver targets and the
# MAGIC   namespace binding. Any FAIL stops the notebook before a single write.
# MAGIC - An engine self-check runs the Spark transformations and the pure-Python
# MAGIC   reference on a small synthetic probe batch and refuses to continue if
# MAGIC   they disagree.
# MAGIC - Only rows of this batch and its delivered files are read. Bronze is
# MAGIC   never written.
# MAGIC - One Silver namespace (catalog, silver schema, table prefix) holds one
# MAGIC   scenario (profile and variant): demo and small never mix.
# MAGIC - Tables are created with the writer's default mode, then changed only
# MAGIC   with `MERGE` by business key; rows are never deleted or overwritten.
# MAGIC   Rerunning an identical batch changes nothing.
# MAGIC
# MAGIC **Widgets** (`run_id` may stay empty; a new one is generated)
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
# MAGIC `bronze_support.py`, `silver_support.py` and `silver_spark.py`
# MAGIC (Python workspace files). See docs/runbook.md section 6.

# COMMAND ----------

import uuid
from datetime import UTC, datetime

import bronze_support as bs
import silver_spark
import silver_support as ss

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters and session time zone
# MAGIC
# MAGIC `spark` and `dbutils` are the notebook's existing objects. The session
# MAGIC time zone is set to UTC so timestamps parse, compare and convert to
# MAGIC dates in UTC (architecture section 3).

# COMMAND ----------

spark = globals().get("spark")
dbutils = globals().get("dbutils")
if dbutils is None:
    raise ss.SilverError("dbutils is unavailable: run this notebook in Databricks")
if spark is not None:
    spark.conf.set("spark.sql.session.timeZone", ss.UTC_ZONE)

for name in ss.PARAMETER_NAMES:
    dbutils.widgets.text(name, "", name)
parameters = {name: dbutils.widgets.get(name) for name in ss.PARAMETER_NAMES}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Preflight (nothing is written)

# COMMAND ----------

params, report = silver_spark.run_preflight(spark, parameters, lambda: uuid.uuid4().hex)
print(bs.format_rows(report.rows()))
failures = report.failures()
if failures or params is None:
    raise ss.SilverError(
        f"Silver preflight FAILED with {len(failures)} failing check(s): "
        + "; ".join(f"{c.dataset} {c.name}: {c.detail}" for c in failures)
    )
print(f"Preflight PASSED for batch {params.batch_id}, run {params.run_id}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Engine self-check (synthetic probe batch, in memory)
# MAGIC
# MAGIC Runs every Silver rule twice (first run, then replay) in Spark and in
# MAGIC the pure-Python reference that the local tests cover. The probe rows
# MAGIC are synthetic, start with `P`, and are never written anywhere.

# COMMAND ----------

run_utc = datetime.now(UTC)
parity = silver_spark.parity_check(spark, run_utc)
if parity:
    raise ss.SilverError("Engine self-check FAILED: " + "; ".join(parity))
print("Engine self-check PASSED: Spark matches the reference on the probe batch.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transform (in memory) and account for every received row
# MAGIC
# MAGIC `received = accepted + duplicate + superseded + rejected` must hold per
# MAGIC dataset, and `received` must equal the verified Bronze count. Warning
# MAGIC rows (ownership exceptions, reference warnings) are part of `accepted`.

# COMMAND ----------

store = silver_spark.SparkSilverStore(spark, params)
inputs = {
    d: store.bronze(d, params.batch_id, bs.DATASETS[d].file_name)
    for d in params.datasets
}
existing = {
    d: store.current(params.silver_table(d), ss.silver_columns(d))
    for d in params.datasets
}
existing_quarantine = store.current(
    params.silver_table(ss.QUARANTINE_TABLE), list(ss.QUARANTINE_COLUMNS)
)
result = silver_spark.transform(
    inputs, existing, existing_quarantine, params.datasets, params.run_id, run_utc
)

problems = []
for dataset, counts in result.accounting.items():
    problems += ss.balance_problems(counts)
    if counts.received != report.counts[dataset]:
        problems.append(
            f"{dataset}: received {counts.received}, Bronze verified "
            f"{report.counts[dataset]}"
        )
# Rows each Silver table must hold after the write; computed before any write.
expected_rows = {d: result.tables[d].count() for d in params.datasets}
for dataset in params.datasets:
    spec = ss.DATASETS[dataset]
    groups = [list(spec.key)] + ([list(spec.unique[0])] if spec.unique else [])
    for columns in groups:
        distinct = result.tables[dataset].select(*columns).distinct().count()
        if distinct != expected_rows[dataset]:
            problems.append(f"{dataset}: {columns} would not be unique")
print(bs.format_rows([c.as_row() for c in result.accounting.values()]))
if problems:
    raise ss.SilverError("Silver accounting FAILED: " + "; ".join(problems))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write
# MAGIC
# MAGIC Order: missing tables, a `STARTED` run event, the quarantine (insert
# MAGIC only), then each dataset in dependency order with `MERGE`, a stored
# MAGIC count and uniqueness check, and a `COMPLETED` event per dataset.
# MAGIC
# MAGIC The tables are not written in one transaction. If the run stops
# MAGIC midway, rerun it with the same widgets: every step is idempotent, so the
# MAGIC rerun completes the missing tables and leaves finished ones unchanged.

# COMMAND ----------

targets = [(d, params.silver_table(d), ss.silver_columns(d)) for d in params.datasets]
targets += [
    (
        ss.QUARANTINE_TABLE,
        params.silver_table(ss.QUARANTINE_TABLE),
        list(ss.QUARANTINE_COLUMNS),
    ),
    (ss.RUN_TABLE, params.run_table, list(ss.RUN_COLUMNS)),
]
for _, table, columns in targets:
    store.ensure_table(table, columns)

batch = report.batch
store.record_run(ss.run_event(params, batch, ss.RUN_ALL, ss.STARTED, datetime.now(UTC)))
try:
    # Quarantine first: its rows are decided against the state before this run.
    store.merge_quarantine(result.new_quarantine)
    for dataset in params.datasets:
        store.merge_state(dataset, result.tables[dataset])
        written = store.written_problems(dataset, expected_rows[dataset])
        if written:
            raise ss.SilverError("; ".join(written))
        store.record_run(
            ss.run_event(
                params,
                batch,
                dataset,
                ss.COMPLETED,
                datetime.now(UTC),
                result.accounting[dataset],
            )
        )
except Exception as error:
    store.record_run(
        ss.run_event(
            params,
            batch,
            ss.RUN_ALL,
            ss.FAILED,
            datetime.now(UTC),
            detail=silver_spark.short_error(error),
        )
    )
    raise
store.record_run(
    ss.run_event(params, batch, ss.RUN_ALL, ss.COMPLETED, datetime.now(UTC))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC `accepted`, `duplicate`, `superseded` and `rejected` classify the rows
# MAGIC received from Bronze. `inserted`, `updated` and `unchanged` describe the
# MAGIC Silver table. An identical replay shows the same classification with
# MAGIC `inserted = updated = 0` and `quarantine_inserted = 0`.

# COMMAND ----------

print(f"batch {params.batch_id}, run {params.run_id}, namespace {params.namespace}")
print(bs.format_rows([c.as_row() for c in result.accounting.values()]))
