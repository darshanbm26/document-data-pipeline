"""Local source extraction into verified, manifest-described batches (T5).

Reads EMS CSV files, DMS MySQL tables, the RMS REST API and WMS JSON lines, and
writes one immutable batch per delivery to ``data/extracted/<batch_id>/``
(architecture sections 4 and 15). Nothing here uploads to Databricks.
"""
