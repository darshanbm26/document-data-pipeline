"""Spark and Delta side of the Silver notebook (Databricks only, T7).

A plain Python module imported by ``02_silver.py``. It receives the notebook's
existing ``spark`` session and never creates one. The rules come from
``silver_support.DATASETS``; this file compiles them into native Spark column
expressions, window functions and joins:

- conversions use ``try_cast`` behind strict regular expressions, so an
  impossible value such as ``2027-02-30`` becomes a reason code instead of
  stopping the job under ANSI mode;
- no Python UDF, ``toPandas`` or row-by-row driver loop touches the batch;
  ``collect`` is used only for small summaries and for the probe batch;
- Bronze is only read, and only the rows of the requested batch and file;
- Silver tables are written with ``MERGE`` by business key and change
  detection, so an identical rerun changes nothing; nothing is overwritten,
  truncated or deleted.

PySpark is not installed locally, so this module is not covered by pytest.
``parity_check`` runs it against ``silver_support.run_reference`` on the
synthetic probe batch in Databricks before any table is written.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from functools import reduce
from typing import Any

import bronze_support as bs
import silver_support as ss
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

SPARK_TYPES = {
    "string": T.StringType(),
    "timestamp": T.TimestampType(),
    "date": T.DateType(),
    "int": T.IntegerType(),
    "bigint": T.LongType(),
    "boolean": T.BooleanType(),
    "array<string>": T.ArrayType(T.StringType(), True),
}
JSON_OPTIONS = {
    "ignoreNullFields": "false",
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
    "dateFormat": "yyyy-MM-dd",
}
DETAILS_SCHEMA = T.StructType(
    [T.StructField(name, T.StringType(), True) for name, _ in ss.DETAIL_FIELDS]
)
LINEAGE = [name for name, _ in ss.LINEAGE_COLUMNS]
# Internal working columns; none of them reaches a Silver table.
REASONS, CATEGORY, ACTION, DECISION = "_reasons", "_category", "_action", "_decision"
PAYLOAD, PAYLOAD_FORMAT, KEY_TEXT = "_payload", "_payload_format", "_key_text"
TIE, CLASH, WINNER = "TIE", "CLASH", "WINNER"


def struct_type(columns: list[tuple[str, str]]) -> T.StructType:
    return T.StructType(
        [T.StructField(name, SPARK_TYPES[kind], True) for name, kind in columns]
    )


def short_error(error: Exception) -> str:
    text = str(error).strip().splitlines()[0] if str(error).strip() else ""
    return f"{type(error).__name__}: {text[:300]}"


def _null(kind: str = "string") -> Column:
    return F.lit(None).cast(kind)


def _codes(pairs: list[tuple[Column, str]]) -> Column:
    """Sorted, distinct array of the codes whose condition is true."""
    if not pairs:
        return F.array().cast("array<string>")
    items = F.array(*[F.when(cond, F.lit(code)) for cond, code in pairs])
    return F.array_sort(
        F.array_distinct(F.filter(items, lambda item: item.isNotNull()))
    ).cast("array<string>")


def _all(conditions: list[Column]) -> Column:
    return reduce(lambda a, b: a & b, conditions)


def _any(conditions: list[Column]) -> Column:
    return reduce(lambda a, b: a | b, conditions)


# ---------------------------------------------------------------------------
# Prepare: conversion and row-level validation (mirrors prepare_row)
# ---------------------------------------------------------------------------


def _trimmed(column: Column) -> Column:
    text = F.regexp_replace(column, ss.TRIM_PATTERN, "")
    return F.when(text == "", _null()).otherwise(text)


def _try_cast(name: str, kind: str) -> Column:
    # try_cast returns NULL for impossible values instead of raising under ANSI.
    return F.expr(f"try_cast(`{name}` AS {kind.upper()})")


def _convert(spec: ss.FieldSpec, text: str, bronze_type: str):
    """(value, invalid condition or None) for one field of the working frame.

    ``text`` names the working column: trimmed text for Bronze strings, or the
    typed Parquet value passed through.
    """
    value = F.col(text)
    if bronze_type != "string":  # typed Parquet value
        return value, None
    kind = spec.kind
    if kind == ss.TEXT:
        return value, None
    if kind == ss.CODE:
        return F.upper(value), None
    if kind == ss.NAME:
        alias = F.upper(F.regexp_replace(value, ss.INNER_SPACE_PATTERN, " "))
        mapped = value
        for spelling, canonical in ss.HR_NAME_ALIASES.items():
            mapped = F.when(alias == spelling, F.lit(canonical)).otherwise(mapped)
        return mapped, None
    if kind == ss.STATUS:
        status = F.upper(value)
        invalid = status.isNotNull() & ~status.isin(*spec.allowed)
        return F.when(invalid, _null()).otherwise(status), invalid
    if kind == ss.BOOLEAN:
        lowered = F.lower(value)
        parsed = F.when(lowered.isin(*ss.TRUE_VALUES), F.lit(True)).when(
            lowered.isin(*ss.FALSE_VALUES), F.lit(False)
        )
    elif kind == ss.DATE:
        parsed = F.when(value.rlike(ss.DATE_PATTERN), _try_cast(text, "date"))
    elif kind == ss.TIMESTAMP:
        parsed = F.when(value.rlike(ss.TIMESTAMP_PATTERN), _try_cast(text, "timestamp"))
    elif kind == ss.INT:
        parsed = F.when(value.rlike(ss.INT_PATTERN), _try_cast(text, "int"))
    elif kind == ss.BIGINT:
        parsed = F.when(value.rlike(ss.BIGINT_PATTERN), _try_cast(text, "bigint"))
    elif kind == ss.DETAILS:
        # A JSON object only: json_object_keys is NULL for any other value.
        is_object = F.expr(f"json_object_keys(`{text}`)").isNotNull()
        parsed = F.when(is_object, F.from_json(value, DETAILS_SCHEMA))
    else:  # pragma: no cover - specs are static
        raise ValueError(f"unknown field kind {kind}")
    return parsed, value.isNotNull() & parsed.isNull()


def prepare(dataset: str, bronze: DataFrame) -> DataFrame:
    """Bronze rows of one batch -> typed values, lineage, payload and reasons."""
    spec = ss.DATASETS[dataset]
    contract = bs.DATASETS[dataset]
    bronze_types = dict(bs.bronze_columns(dataset))

    if contract.file_format == bs.JSONL:
        payload = F.col(bs.RAW_PAYLOAD_COLUMN)
    else:
        payload = F.to_json(
            F.struct(*[F.col(name) for name in contract.fields]), JSON_OPTIONS
        )
    # Step 1: trimmed text (or typed value) per field, lineage and payload.
    working = bronze.select(
        *[
            (
                _trimmed(F.col(f.name))
                if bronze_types[f.name] == "string"
                else F.col(f.name)
            ).alias(f"_t_{f.name}")
            for f in spec.fields
        ],
        F.col(bs.BATCH_ID_COLUMN).alias("batch_id"),
        F.col(bs.SOURCE_SYSTEM_COLUMN).alias("source_system"),
        F.col(bs.SOURCE_FILE_COLUMN).alias("source_file"),
        F.col(bs.POSITION_COLUMN).alias("source_row_position"),
        payload.alias(PAYLOAD),
    )

    # Step 2: typed values and the reasons of each row.
    values: list[Column] = []
    reasons: list[tuple[Column, str]] = []
    typed: dict[str, Column] = {}
    for f in spec.fields:
        text = f"_t_{f.name}"
        value, invalid = _convert(f, text, bronze_types[f.name])
        if invalid is not None:
            reasons.append((invalid, ss.INVALID_REASON[f.kind]))
        if f.kind == ss.DETAILS:
            for name, kind in ss.DETAIL_FIELDS:
                part = _trimmed(value.getField(name))
                part = F.upper(part) if kind == ss.CODE else part
                values.append(part.alias(name))
            continue
        typed[f.name] = value
        values.append(value.alias(f.name))
        if f.required:
            missing = F.col(text).isNull()
            code = (
                ss.MISSING_PRIMARY_ID
                if f.name in spec.key
                else ss.MISSING_REQUIRED_FIELD
            )
            reasons.append((missing, code))
    column_types = dict(ss.business_columns(dataset))
    for rule in spec.rules:
        value = typed[rule.field]
        if rule.kind == "positive":
            reasons.append((value <= 0, rule.reason))
        elif rule.kind == "nonnegative":
            reasons.append((value < 0, rule.reason))
        else:
            other = typed[rule.other or ""]
            if column_types[rule.other or ""] == "timestamp":
                other = F.to_date(other)  # UTC date: the session zone is UTC
            reasons.append((value < other, rule.reason))

    return working.select(
        *values,
        *LINEAGE,
        PAYLOAD,
        F.lit(ss.PAYLOAD_FORMATS[contract.file_format]).alias(PAYLOAD_FORMAT),
        F.col(f"_t_{spec.key[0]}").cast("string").alias(KEY_TEXT),
        _codes(reasons).alias(REASONS),
    )


# ---------------------------------------------------------------------------
# Resolve: duplicates, current rows, ties, uniqueness (mirrors resolve)
# ---------------------------------------------------------------------------

OUTCOME_EXTRA = [PAYLOAD, PAYLOAD_FORMAT, KEY_TEXT]


def _outcome(frame: DataFrame, names: list[str], category, reasons, action):
    return frame.select(
        *names,
        *LINEAGE,
        *OUTCOME_EXTRA,
        (F.lit(category) if isinstance(category, str) else category).alias(CATEGORY),
        reasons.cast("array<string>").alias(REASONS),
        (action if isinstance(action, Column) else _null()).alias(ACTION),
    )


def resolve(dataset: str, prepared: DataFrame, existing: DataFrame):
    """Returns (outcomes, state): one outcome per received row, and the new
    current rows (business columns and lineage, before flags are derived)."""
    spec = ss.DATASETS[dataset]
    names = ss.business_names(dataset)
    key = list(spec.key)
    empty = F.array().cast("array<string>")

    invalid = prepared.where(F.size(REASONS) > 0)
    rejected_rows = _outcome(invalid, names, ss.REJECTED, F.col(REASONS), None)

    valid = prepared.where(F.size(REASONS) == 0)
    # Exact duplicates: identical business values; the first position is kept.
    ranked = valid.withColumn(
        "_dup",
        F.row_number().over(
            Window.partitionBy(*names).orderBy(F.col("source_row_position"))
        ),
    )
    duplicates = _outcome(ranked.where("_dup > 1"), names, ss.DUPLICATE, empty, None)
    candidates = ranked.where("_dup = 1").drop("_dup")

    by_key = Window.partitionBy(*key)
    if spec.order_by:
        order = F.col(spec.order_by)
        candidates = candidates.withColumn("_newest", F.max(order).over(by_key))
        candidates = candidates.withColumn(
            "_at_newest",
            F.sum(F.when(order == F.col("_newest"), 1).otherwise(0)).over(by_key),
        )
        stage = (
            F.when(order < F.col("_newest"), F.lit(ss.SUPERSEDED))
            .when(F.col("_at_newest") > 1, F.lit(TIE))
            .otherwise(F.lit(WINNER))
        )
    else:
        candidates = candidates.withColumn("_at_newest", F.count(F.lit(1)).over(by_key))
        stage = F.when(F.col("_at_newest") > 1, F.lit(TIE)).otherwise(F.lit(WINNER))
    staged = candidates.withColumn(DECISION, stage)
    superseded = _outcome(
        staged.where(F.col(DECISION) == ss.SUPERSEDED),
        names,
        ss.SUPERSEDED,
        empty,
        None,
    )
    ties = _outcome(
        staged.where(F.col(DECISION) == TIE),
        names,
        ss.REJECTED,
        F.array(F.lit(ss.CONFLICTING_TIE)),
        None,
    )

    # Compare each winner with the current Silver row of its key.
    current = existing.select(
        F.lit(True).alias("_e_present"),
        *[F.col(name).alias(f"_e_{name}") for name in names],
    )
    winners = staged.where(F.col(DECISION) == WINNER).join(
        current, on=[F.col(k) == F.col(f"_e_{k}") for k in key], how="left"
    )
    same = _all([F.col(n).eqNullSafe(F.col(f"_e_{n}")) for n in names])
    decision = F.when(F.col("_e_present").isNull(), F.lit(ss.INSERT))
    if spec.order_by:
        mine, theirs = F.col(spec.order_by), F.col(f"_e_{spec.order_by}")
        decision = decision.when(theirs > mine, F.lit(ss.SUPERSEDED)).when(
            theirs < mine, F.lit(ss.UPDATE)
        )
    decision = decision.when(same, F.lit(ss.UNCHANGED)).otherwise(F.lit(TIE))
    winners = winners.withColumn(DECISION, decision)
    accepted_actions = [ss.INSERT, ss.UPDATE, ss.UNCHANGED]

    if spec.unique:
        fields, _ = spec.unique
        accepted = winners.where(F.col(DECISION).isin(*accepted_actions))
        kept = existing.join(accepted.select(*key), on=key, how="left_anti")
        owners = kept.select(*key, *fields).unionByName(accepted.select(*key, *fields))
        clashing = (
            owners.groupBy(*fields)
            .agg(F.countDistinct(*key).alias("_owners"))
            .where("_owners > 1")
            .select(*fields, F.lit(True).alias("_clash"))
        )
        winners = winners.join(clashing, on=list(fields), how="left").withColumn(
            DECISION,
            F.when(
                F.col(DECISION).isin(*accepted_actions) & F.col("_clash").isNotNull(),
                F.lit(CLASH),
            ).otherwise(F.col(DECISION)),
        )

    category = (
        F.when(F.col(DECISION).isin(*accepted_actions), F.lit(ss.ACCEPTED))
        .when(F.col(DECISION) == ss.SUPERSEDED, F.lit(ss.SUPERSEDED))
        .otherwise(F.lit(ss.REJECTED))
    )
    winner_reasons = (
        F.when(F.col(DECISION) == TIE, F.array(F.lit(ss.CONFLICTING_TIE)))
        .when(
            F.col(DECISION) == CLASH,
            F.array(F.lit(spec.unique[1] if spec.unique else "")),
        )
        .otherwise(empty)
    )
    action = F.when(F.col(DECISION).isin(*accepted_actions), F.col(DECISION))
    decided = _outcome(winners, names, category, winner_reasons, action)

    outcomes = (
        rejected_rows.unionByName(duplicates)
        .unionByName(superseded)
        .unionByName(ties)
        .unionByName(decided)
    )
    changed = outcomes.where(
        (F.col(CATEGORY) == ss.ACCEPTED) & F.col(ACTION).isin(ss.INSERT, ss.UPDATE)
    ).select(*names, *LINEAGE)
    state = (
        existing.select(*names, *LINEAGE)
        .join(changed.select(*key), on=key, how="left_anti")
        .unionByName(changed)
    )
    return outcomes, state


# ---------------------------------------------------------------------------
# Derive: flags from the full current state (mirrors derive)
# ---------------------------------------------------------------------------


def _found(frame: DataFrame, ref: DataFrame, pairs: list[tuple[str, str]], flag: str):
    """Add boolean column ``flag``: whether (frame.left == ref.right) exists."""
    right = ref.select(
        *[F.col(r).alias(f"_{flag}_{i}") for i, (_, r) in enumerate(pairs)]
    ).distinct()
    joined = frame.join(
        right,
        on=[F.col(left) == F.col(f"_{flag}_{i}") for i, (left, _) in enumerate(pairs)],
        how="left",
    )
    return joined.withColumn(flag, F.col(f"_{flag}_0").isNotNull()).drop(
        *[f"_{flag}_{i}" for i in range(len(pairs))]
    )


def derive(states: dict[str, DataFrame], run_id: str) -> dict[str, DataFrame]:
    emp = states.get("employees")
    dep = states.get("departments")
    doc = states.get("documents")
    ver = states.get("document_versions")
    out: dict[str, DataFrame] = {}

    if "departments" in states:
        frame = _found(
            states["departments"], emp, [("department_head_id", "employee_id")], "_head"
        )
        out["departments"] = frame.withColumn(
            ss.WARNING_COLUMN,
            _codes(
                [
                    (
                        F.col("department_head_id").isNotNull() & ~F.col("_head"),
                        ss.UNKNOWN_DEPARTMENT_HEAD,
                    )
                ]
            ),
        )
    if "employees" in states:
        frame = _found(
            states["employees"], dep, [("department_id", "department_id")], "_dep"
        )
        out["employees"] = frame.withColumn(
            ss.WARNING_COLUMN, _codes([(~F.col("_dep"), ss.UNKNOWN_DEPARTMENT)])
        )
    if "documents" in states:
        frame = _found(
            states["documents"], dep, [("department_id", "department_id")], "_dep"
        )
        owners = emp.select(
            F.col("employee_id").alias("_owner_id"),
            F.col("employment_status").alias("_owner_status"),
        )
        frame = frame.join(owners, F.col("owner_id") == F.col("_owner_id"), "left")
        flag = (
            F.when(F.col("owner_id").isNull(), F.lit(ss.MISSING_OWNER))
            .when(F.col("_owner_id").isNull(), F.lit(ss.INVALID_OWNER))
            .when(
                F.col("_owner_status").isin(*ss.INACTIVE_EMPLOYMENT_STATUSES),
                F.lit(ss.INACTIVE_OWNER),
            )
            .otherwise(F.lit(ss.VALID))
        )
        out["documents"] = frame.withColumn("owner_flag", flag).withColumn(
            ss.WARNING_COLUMN, _codes([(~F.col("_dep"), ss.UNKNOWN_DEPARTMENT)])
        )
    if "document_versions" in states:
        frame = ver.withColumn("_previous", F.col("version_number") - 1)
        frame = _found(frame, doc, [("document_id", "document_id")], "_parent")
        frame = _found(
            frame,
            ver,
            [("document_id", "document_id"), ("_previous", "version_number")],
            "_has_previous",
        )
        frame = _found(frame, emp, [("modified_by", "employee_id")], "_modifier")
        newest = F.max("version_number").over(Window.partitionBy("document_id"))
        out["document_versions"] = frame.withColumn(
            "is_latest_version", F.col("version_number") == newest
        ).withColumn(
            ss.WARNING_COLUMN,
            _codes(
                [
                    (~F.col("_parent"), ss.MISSING_PARENT_DOCUMENT),
                    (
                        (F.col("version_number") > 1) & ~F.col("_has_previous"),
                        ss.VERSION_GAP,
                    ),
                    (~F.col("_modifier"), ss.UNKNOWN_MODIFIER),
                ]
            ),
        )
    if "records" in states:
        out["records"] = states["records"].withColumn(ss.WARNING_COLUMN, _codes([]))
    if "document_activities" in states:
        frame = _found(
            states["document_activities"], doc, [("document_id", "document_id")], "_doc"
        )
        frame = _found(
            frame,
            ver,
            [("document_id", "document_id"), ("version_number", "version_number")],
            "_version",
        )
        frame = _found(frame, emp, [("performed_by", "employee_id")], "_actor")
        out["document_activities"] = frame.withColumn(
            ss.WARNING_COLUMN,
            _codes(
                [
                    (~F.col("_doc"), ss.UNKNOWN_DOCUMENT),
                    (~F.col("_version"), ss.UNKNOWN_VERSION),
                    (~F.col("_actor"), ss.UNKNOWN_ACTOR),
                ]
            ),
        )
    return {
        dataset: frame.withColumn(ss.RUN_ID_COLUMN, F.lit(run_id)).select(
            *[
                F.col(name).cast(kind).alias(name)
                for name, kind in ss.silver_columns(dataset)
            ]
        )
        for dataset, frame in out.items()
    }


# ---------------------------------------------------------------------------
# One Silver run in memory (no writes)
# ---------------------------------------------------------------------------


@dataclass
class SparkResult:
    tables: dict[str, DataFrame]
    outcomes: dict[str, DataFrame]
    new_quarantine: DataFrame
    accounting: dict[str, ss.Accounting]


def _changes(dataset: str, final: DataFrame, existing: DataFrame) -> dict[str, int]:
    """Rows inserted and updated by writing ``final`` over ``existing``."""
    key = list(ss.DATASETS[dataset].key)
    columns = [n for n, _ in ss.silver_columns(dataset) if n != ss.RUN_ID_COLUMN]
    old = existing.select(
        F.lit(True).alias("_old"), *[F.col(c).alias(f"_o_{c}") for c in columns]
    )
    joined = final.join(old, on=[F.col(k) == F.col(f"_o_{k}") for k in key], how="left")
    differs = _any([~F.col(c).eqNullSafe(F.col(f"_o_{c}")) for c in columns])
    row = joined.agg(
        F.count(F.lit(1)).alias("total"),
        F.sum(F.when(F.col("_old").isNull(), 1).otherwise(0)).alias("inserted"),
        F.sum(F.when(F.col("_old").isNotNull() & differs, 1).otherwise(0)).alias(
            "updated"
        ),
    ).first()
    total, inserted, updated = row["total"], row["inserted"] or 0, row["updated"] or 0
    return {
        "inserted": inserted,
        "updated": updated,
        "unchanged": total - inserted - updated,
    }


def _is_warning(dataset: str) -> Column:
    warning = F.size(ss.WARNING_COLUMN) > 0
    if dataset == "documents":
        warning = warning | (F.col("owner_flag") != ss.VALID)
    return warning


def transform(
    inputs: dict[str, DataFrame],
    existing: dict[str, DataFrame],
    existing_quarantine: DataFrame,
    datasets: tuple[str, ...],
    run_id: str,
    run_utc: datetime,
) -> SparkResult:
    """The whole Silver step for one batch, as DataFrames (mirrors run_reference)."""
    states: dict[str, DataFrame] = {}
    outcomes: dict[str, DataFrame] = {}
    for dataset in datasets:
        outcomes[dataset], states[dataset] = resolve(
            dataset, prepare(dataset, inputs[dataset]), existing[dataset]
        )
    tables = derive(states, run_id)

    quarantine_parts = []
    accounting: dict[str, ss.Accounting] = {}
    for dataset in datasets:
        spec = ss.DATASETS[dataset]
        rejected = (
            outcomes[dataset]
            .where(F.col(CATEGORY) == ss.REJECTED)
            .select(
                F.lit(run_id).alias("run_id"),
                "batch_id",
                F.lit(dataset).alias("dataset"),
                "source_system",
                "source_file",
                "source_row_position",
                F.lit(spec.key[0]).alias("key_field"),
                F.col(KEY_TEXT).alias("business_key"),
                F.array_sort(F.array_distinct(F.col(REASONS))).alias("reason_codes"),
                F.col(PAYLOAD_FORMAT).alias("payload_format"),
                F.col(PAYLOAD).alias("original_payload"),
                F.lit(run_utc).cast("timestamp").alias("quarantined_utc"),
            )
        )
        new = rejected.join(
            existing_quarantine.select(*ss.QUARANTINE_KEY),
            on=list(ss.QUARANTINE_KEY),
            how="left_anti",
        )
        quarantine_parts.append(new)

        key = list(spec.key)
        final_flags = tables[dataset].select(
            *[F.col(k).alias(f"_f_{k}") for k in key],
            _is_warning(dataset).alias("_warning"),
        )
        accepted = (
            outcomes[dataset]
            .where(F.col(CATEGORY) == ss.ACCEPTED)
            .join(
                final_flags, on=[F.col(k) == F.col(f"_f_{k}") for k in key], how="left"
            )
        )
        counts = {
            row[CATEGORY]: row["n"]
            for row in outcomes[dataset]
            .groupBy(CATEGORY)
            .agg(F.count(F.lit(1)).alias("n"))
            .collect()
        }
        warnings = accepted.where(F.col("_warning")).count()
        changes = _changes(dataset, tables[dataset], existing[dataset])
        accounting[dataset] = ss.Accounting(
            dataset=dataset,
            received=sum(counts.values()),
            accepted=counts.get(ss.ACCEPTED, 0),
            duplicate=counts.get(ss.DUPLICATE, 0),
            superseded=counts.get(ss.SUPERSEDED, 0),
            rejected=counts.get(ss.REJECTED, 0),
            warning_rows=warnings,
            quarantine_inserted=new.count(),
            **changes,
        )
    new_quarantine = reduce(DataFrame.unionByName, quarantine_parts)
    return SparkResult(tables, outcomes, new_quarantine, accounting)


# ---------------------------------------------------------------------------
# Engine parity on the synthetic probe batch (runs before any write)
# ---------------------------------------------------------------------------


def rows_as_json(frame: DataFrame, columns: list[str]) -> list[dict[str, Any]]:
    """Small frames only: each row as parsed JSON, so both engines compare alike."""
    payload = F.to_json(F.struct(*[F.col(c) for c in columns]), JSON_OPTIONS)
    return [json.loads(row[0]) for row in frame.select(payload).collect()]


def _frame(spark, rows: list[dict[str, Any]], columns: list[tuple[str, str]]):
    names = [name for name, _ in columns]
    data = [tuple(row.get(name) for name in names) for row in rows]
    return spark.createDataFrame(data, struct_type(columns))


def parity_check(spark, run_utc: datetime) -> list[str]:
    """Run both engines on PROBE_INPUTS twice (first run, then replay).

    Returns the differences; an empty list means Spark reproduced the
    reference result for every Silver table, the quarantine and accounting.
    """
    datasets = ss.DATASET_ORDER
    inputs = {
        d: _frame(spark, ss.PROBE_INPUTS[d], bs.bronze_columns(d)) for d in datasets
    }
    existing = {d: _frame(spark, [], ss.silver_columns(d)) for d in datasets}
    quarantine = _frame(spark, [], list(ss.QUARANTINE_COLUMNS))
    reference_state: dict[str, list[dict[str, Any]]] = {}
    reference_quarantine: list[dict[str, Any]] = []
    problems: list[str] = []
    for attempt, run_id in (("first run", "0" * 32), ("replay", "1" * 32)):
        expected = ss.run_reference(
            ss.PROBE_INPUTS,
            reference_state,
            reference_quarantine,
            datasets,
            run_id,
            run_utc,
        )
        result = transform(inputs, existing, quarantine, datasets, run_id, run_utc)
        tables = {
            d: rows_as_json(result.tables[d], [n for n, _ in ss.silver_columns(d)])
            for d in datasets
        }
        spark_quarantine = quarantine.unionByName(result.new_quarantine)
        quarantine_rows = rows_as_json(
            spark_quarantine, [n for n, _ in ss.QUARANTINE_COLUMNS]
        )
        accounting = {d: result.accounting[d].as_row() for d in datasets}
        problems += [
            f"{attempt}: {p}"
            for p in ss.compare_results(expected, tables, quarantine_rows, accounting)
        ]
        # The replay starts from the state each engine produced itself.
        reference_state, reference_quarantine = expected.tables, expected.quarantine
        existing = {
            d: _frame(
                spark, _typed(tables[d], ss.silver_columns(d)), ss.silver_columns(d)
            )
            for d in datasets
        }
        quarantine = _frame(
            spark,
            _typed(quarantine_rows, list(ss.QUARANTINE_COLUMNS)),
            list(ss.QUARANTINE_COLUMNS),
        )
    return problems


def _typed(rows: list[dict[str, Any]], columns: list[tuple[str, str]]):
    """Parsed JSON rows back to Python values for createDataFrame."""
    converters = {
        "timestamp": lambda v: datetime.fromisoformat(v.replace("Z", "+00:00")),
        "date": lambda v: datetime.fromisoformat(v).date(),
    }
    result = []
    for row in rows:
        result.append(
            {
                name: (
                    converters[kind](row[name])
                    if row[name] is not None and kind in converters
                    else row[name]
                )
                for name, kind in columns
            }
        )
    return result


# ---------------------------------------------------------------------------
# Storage: reads, compatibility, MERGE writes and the run log
# ---------------------------------------------------------------------------


def namespace_checks(spark, params: ss.SilverParameters) -> list[bs.Check]:
    """Catalog and the three mapped schemas. Nothing is created here."""
    checks: list[bs.Check] = []
    try:
        rows = spark.sql(f"SHOW SCHEMAS IN {bs.quote_name(params.catalog)}").collect()
        schemas = {row[0] for row in rows}
        checks.append(bs.Check("catalog.access", ss.PASS, params.catalog))
    except Exception as error:  # any failure means no access
        checks.append(bs.Check("catalog.access", ss.FAIL, short_error(error)))
        return checks
    for role in ss.SCHEMA_ROLES:
        name = params.schemas[role]
        if name in schemas:
            checks.append(
                bs.Check(f"schema.{role}", ss.PASS, f"{params.catalog}.{name}")
            )
        else:
            checks.append(
                bs.Check(
                    f"schema.{role}",
                    ss.FAIL,
                    f"{params.catalog}.{name} not found or not visible; create it "
                    "(runbook section 6) or map the role to an authorized schema",
                )
            )
    return checks


class SparkSilverStore:
    """Facts for ``silver_support.run_preflight`` and the Delta writes."""

    def __init__(self, spark, params: ss.SilverParameters) -> None:
        self.spark = spark
        self.params = params

    def exists(self, name: str) -> bool:
        return bool(self.spark.catalog.tableExists(name.replace("`", "")))

    def table_problems(self, name: str, expected: list[tuple[str, str]]) -> list[str]:
        if not self.exists(name):
            return [ss.MISSING_TABLE]
        try:
            table_format = self.spark.sql(f"DESCRIBE DETAIL {name}").first()["format"]
        except Exception as error:  # views and other objects fail
            return [f"cannot describe existing object ({short_error(error)})"]
        if str(table_format).lower() != "delta":
            return [f"exists as {table_format}, not a Delta table"]
        actual = [
            (f.name, f.dataType.simpleString()) for f in self.spark.table(name).schema
        ]
        return bs.column_problems(actual, expected)

    def saved_deliveries(self, batch_id: str) -> list[dict[str, Any]]:
        table = self.spark.table(self.params.delivery_table)
        return [
            r.asDict() for r in table.where(F.col("batch_id") == batch_id).collect()
        ]

    def bronze_stats(self, dataset: str, batch_id: str, source_file: str):
        position = F.col(bs.POSITION_COLUMN)
        row = (
            self.bronze(dataset, batch_id, source_file)
            .agg(
                F.count(F.lit(1)).alias("rows"),
                F.countDistinct(position).alias("positions"),
                F.min(position).alias("first"),
                F.max(position).alias("last"),
            )
            .first()
        )
        return bs.RowStats(row["rows"], row["positions"], row["first"], row["last"])

    def run_events(self) -> list[dict[str, Any]]:
        if not self.exists(self.params.run_table):
            return []
        rows = (
            self.spark.table(self.params.run_table)
            .where(F.col("silver_namespace") == self.params.namespace)
            .select("run_id", "profile", "variant")
            .distinct()
            .collect()
        )
        return [row.asDict() for row in rows]

    def bronze(self, dataset: str, batch_id: str, source_file: str) -> DataFrame:
        """Only this batch's rows of this delivered file; Bronze is never written."""
        return (
            self.spark.table(self.params.bronze_table(dataset))
            .where(
                (F.col(bs.BATCH_ID_COLUMN) == batch_id)
                & (F.col(bs.SOURCE_FILE_COLUMN) == source_file)
            )
            .select(*[name for name, _ in bs.bronze_columns(dataset)])
        )

    def current(self, table: str, columns: list[tuple[str, str]]) -> DataFrame:
        if self.exists(table):
            return self.spark.table(table).select(*[name for name, _ in columns])
        return self.spark.createDataFrame([], struct_type(columns))

    def ensure_table(self, table: str, columns: list[tuple[str, str]]) -> None:
        if not self.exists(table):
            # Default writer mode: creates the table, fails if it appeared meanwhile.
            self.spark.createDataFrame([], struct_type(columns)).write.format(
                "delta"
            ).saveAsTable(table)

    def merge_state(self, dataset: str, frame: DataFrame) -> None:
        """Upsert the new current state by business key, updating only rows
        whose values changed; silver_run_id records the run that last changed
        a row. No row is deleted."""
        table = self.params.silver_table(dataset)
        key = ss.DATASETS[dataset].key
        columns = [n for n, _ in ss.silver_columns(dataset)]
        data = [c for c in columns if c != ss.RUN_ID_COLUMN]
        run = f"'{self.params.run_id}'"  # validated: 32 hexadecimal characters
        view = f"silver_src_{dataset}_{self.params.run_id}"
        match = " AND ".join(f"t.`{k}` = s.`{k}`" for k in key)
        changed = " OR ".join(f"NOT (t.`{c}` <=> s.`{c}`)" for c in data)
        updates = ", ".join(f"t.`{c}` = s.`{c}`" for c in data)
        names = ", ".join(f"`{c}`" for c in columns)
        values = ", ".join(
            run if c == ss.RUN_ID_COLUMN else f"s.`{c}`" for c in columns
        )
        frame.createOrReplaceTempView(view)
        try:
            self.spark.sql(
                f"MERGE INTO {table} AS t USING `{view}` AS s ON {match} "
                f"WHEN MATCHED AND ({changed}) "
                f"THEN UPDATE SET {updates}, t.`{ss.RUN_ID_COLUMN}` = {run} "
                f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})"
            )
        finally:
            self.spark.catalog.dropTempView(view)

    def merge_quarantine(self, frame: DataFrame) -> None:
        """Insert rejected rows not yet quarantined (one row per source row)."""
        table = self.params.silver_table(ss.QUARANTINE_TABLE)
        view = f"silver_quarantine_{self.params.run_id}"
        frame.createOrReplaceTempView(view)
        try:
            self.spark.sql(
                f"MERGE INTO {table} AS t USING `{view}` AS s ON "
                + " AND ".join(f"t.`{k}` = s.`{k}`" for k in ss.QUARANTINE_KEY)
                + " WHEN NOT MATCHED THEN INSERT *"
            )
        finally:
            self.spark.catalog.dropTempView(view)

    def record_run(self, event: dict[str, Any]) -> None:
        values = tuple(event[name] for name, _ in ss.RUN_COLUMNS)
        self.spark.createDataFrame(
            [values], struct_type(list(ss.RUN_COLUMNS))
        ).write.format("delta").mode("append").saveAsTable(self.params.run_table)

    def written_problems(self, dataset: str, expected_rows: int) -> list[str]:
        """After the MERGE: row count and uniqueness of the stored table."""
        spec = ss.DATASETS[dataset]
        table = self.spark.table(self.params.silver_table(dataset))
        problems = []
        stored = table.count()
        if stored != expected_rows:
            problems.append(
                f"{dataset}: {stored} rows stored, {expected_rows} expected"
            )
        groups = [list(spec.key)] + ([list(spec.unique[0])] if spec.unique else [])
        for columns in groups:
            repeated = table.groupBy(*columns).count().where("count > 1").count()
            if repeated:
                problems.append(f"{dataset}: {repeated} repeated {columns} values")
        return problems


def run_preflight(spark, raw: dict[str, str], new_run_id):
    zone = spark.conf.get("spark.sql.session.timeZone") if spark is not None else None
    return ss.run_preflight(
        raw,
        spark_available=spark is not None,
        session_time_zone=zone,
        new_run_id=new_run_id,
        namespace_checks=lambda params: namespace_checks(spark, params),
        store_factory=lambda params: SparkSilverStore(spark, params),
    )
