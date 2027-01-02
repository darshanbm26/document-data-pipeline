# Databricks notebook source
# MAGIC %md
# MAGIC # 00_preflight: verify namespace, storage and batch (T6)
# MAGIC
# MAGIC Checks one manually uploaded batch before anything is loaded into Bronze.
# MAGIC It writes nothing: no table, schema or volume is created or changed.
# MAGIC
# MAGIC **Before running**
# MAGIC
# MAGIC 1. Open this notebook from the Git folder (or workspace folder) that also
# MAGIC    holds `bronze_support.py` and `bronze_spark.py`; they are imported as
# MAGIC    workspace files.
# MAGIC 2. Upload the batch files to `<volume_root>/batches/<batch_id>/`, with
# MAGIC    `manifest.json` last (docs/runbook.md section 5).
# MAGIC 3. Fill in every widget at the top of the notebook. No value is assumed.
# MAGIC
# MAGIC | Widget | Example |
# MAGIC |---|---|
# MAGIC | `catalog` | `workspace` |
# MAGIC | `schema_mapping` | `{"bronze": "bronze", "audit": "audit"}` |
# MAGIC | `volume_root` | `/Volumes/workspace/landing/batches_volume` |
# MAGIC | `profile` | `demo` or `small` |
# MAGIC | `batch_id` | `demo-live-001` |
# MAGIC | `reporting_date` | `2026-12-30` |
# MAGIC | `table_prefix` | empty, or e.g. `ddp_` when sharing a schema |
# MAGIC | `chunk_size` | empty (5000) |
# MAGIC
# MAGIC **Result:** every check is reported as PASS, FAIL or SKIPPED. The last cell
# MAGIC raises an error if any check failed, so a job or "Run all" stops before
# MAGIC `01_bronze`. `01_bronze` repeats all of these checks itself.

# COMMAND ----------

import bronze_spark
import bronze_support as bs

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters
# MAGIC
# MAGIC `spark` and `dbutils` are the notebook's existing objects; this notebook
# MAGIC never creates a Spark session.

# COMMAND ----------

spark = globals().get("spark")
dbutils = globals().get("dbutils")
if dbutils is None:
    raise bs.BronzeError("dbutils is unavailable: run this notebook in Databricks")

for name in bs.PARAMETER_NAMES:
    dbutils.widgets.text(name, "", name)
parameters = {name: dbutils.widgets.get(name) for name in bs.PARAMETER_NAMES}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks
# MAGIC
# MAGIC Order: Spark session, parameters, catalog, schemas, volume, batch folder,
# MAGIC manifest (JSON, keys, schema version, identity, datasets), unexpected files,
# MAGIC then per dataset: path safety, entry, existence, bytes, SHA-256 of the
# MAGIC original bytes, parsing and record count. Finally existing table
# MAGIC compatibility and the replay decision (LOAD, SKIP, RECOVER or REJECT).

# COMMAND ----------

params, report = bronze_spark.run_preflight(spark, parameters)
print(bs.format_rows(report.rows()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verified counts

# COMMAND ----------

if report.files:
    print(
        bs.format_rows(
            [
                {
                    "dataset": verified.dataset,
                    "file": verified.entry["file"],
                    "bytes": verified.entry["bytes"],
                    "manifest_rows": verified.entry["row_count"],
                    "counted_rows": verified.counted,
                }
                for verified in report.files.values()
            ]
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Outcome
# MAGIC
# MAGIC Raises when any check failed, so dependent cells and notebooks stop.

# COMMAND ----------

failures = report.failures()
if failures:
    raise bs.BronzeError(
        f"Preflight FAILED with {len(failures)} failing check(s): "
        + "; ".join(f"{c.dataset} {c.name}: {c.detail}" for c in failures)
    )
print(f"Preflight PASSED for batch {params.batch_id} ({params.mode} mode).")
