# Databricks notebook source
# MAGIC %md
# MAGIC # 01_bronze: load verified files into Bronze Delta tables (T6)
# MAGIC
# MAGIC Loads one verified batch from `<volume_root>/batches/<batch_id>/` into one
# MAGIC Delta table per dataset in the mapped bronze schema:
# MAGIC `departments`, `employees`, `documents` (demo and full) and
# MAGIC `document_versions`, `records`, `document_activities` (full only).
# MAGIC
# MAGIC **Safety**
# MAGIC
# MAGIC - All `00_preflight` checks run again here first. Any FAIL stops the
# MAGIC   notebook before a single write.
# MAGIC - Raw values are kept: CSV fields as text, Parquet types as exported,
# MAGIC   JSON Lines fields as text plus the original line in `_raw_payload`.
# MAGIC   No Silver cleaning, deduplication or reconciliation happens here.
# MAGIC - Metadata columns: `_batch_id`, `_source_system`, `_source_file`,
# MAGIC   `_source_row_position` (assigned by the file reader) and
# MAGIC   `_ingestion_timestamp`.
# MAGIC - Tables are created with the writer's default mode and then only
# MAGIC   appended to; nothing is overwritten.
# MAGIC - Delivery events (STARTED, COMPLETED) are saved in
# MAGIC   `<audit schema>.bronze_deliveries`. An identical replay is skipped,
# MAGIC   changed content under the same batch ID is rejected, and an interrupted
# MAGIC   load is completed using the key (batch, file, position).
# MAGIC
# MAGIC Use the same widget values as `00_preflight`.

# COMMAND ----------

import uuid
from datetime import UTC, datetime

import bronze_spark
import bronze_support as bs

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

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
# MAGIC ## Verification (cannot be bypassed)

# COMMAND ----------

params, report = bronze_spark.run_preflight(spark, parameters)
print(bs.format_rows(report.rows()))
failures = report.failures()
if failures:
    raise bs.BronzeError(
        "Bronze load refused, preflight FAILED: "
        + "; ".join(f"{c.dataset} {c.name}: {c.detail}" for c in failures)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load
# MAGIC
# MAGIC One ingestion timestamp and one attempt ID are used for this run. Rows
# MAGIC are sent to Spark in chunks of `chunk_size` in file order.

# COMMAND ----------

store = bronze_spark.SparkBronzeStore(spark, params)
ingestion_timestamp = datetime.now(UTC)
attempt_id = uuid.uuid4().hex
try:
    summary = bs.load_batch(
        store,
        report,
        params,
        ingestion_timestamp,
        attempt_id,
        clock=lambda: datetime.now(UTC),
    )
except bs.BronzeLoadError as error:
    if error.summary:
        print(bs.format_rows(error.summary))
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC Counts compare rows of **this batch and file only**, never the whole
# MAGIC table. A first run inserts every row; an identical replay inserts 0 and
# MAGIC reports `REPLAY_SKIPPED`. Datasets outside demo mode are `SKIPPED`.

# COMMAND ----------

print(f"batch {params.batch_id}, attempt {attempt_id}")
print(bs.format_rows(summary))
