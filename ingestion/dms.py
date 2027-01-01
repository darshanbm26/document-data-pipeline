"""DMS extraction: read-only MySQL queries written to Parquet in chunks.

Safety and consistency (architecture sections 4, 11 and 12):

* After connecting, ``SELECT DATABASE()`` must name the configured database,
  so a misrouted connection is never extracted.
* Only allowlisted tables from :mod:`ingestion.contracts` are queried, with
  explicit column lists and ``ORDER BY`` the primary key. No table or column
  name ever comes from user input, and no statement changes data.
* Both tables are read inside one ``READ ONLY`` transaction started ``WITH
  CONSISTENT SNAPSHOT`` at ``REPEATABLE READ``. Documents and their versions
  therefore come from the same point in time, even if the source changes
  during the extraction. The transaction is rolled back at the end.
* Rows are fetched ``chunk_size`` at a time from an unbuffered cursor and
  written as one Parquet row group each, so memory stays bounded.
* Types follow the MySQL DDL: VARCHAR/TEXT as string, INT as int32, BIGINT as
  int64, DATE as date32 and DATETIME(6) as microsecond timestamps labelled
  UTC (the project stores every DATETIME in UTC). NULL stays null.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from config.settings import MySQLSettings
from ingestion.batch import ExtractionError, file_sha256
from ingestion.contracts import DATASETS, DMS

DMS_TABLES = ("documents", "document_versions")
MAX_CHUNK_SIZE = 100_000
CONNECTION_TIMEOUT_SECONDS = 10


@dataclass
class TableExtract:
    dataset: str
    path: Path
    row_count: int
    sha256: str
    document_ids: set[str] = field(default_factory=set)
    # documents only: value counts for the cross-source alignment check.
    department_ids: Counter[str] = field(default_factory=Counter)
    owner_ids: Counter[str] = field(default_factory=Counter)


def select_statement(dataset: str) -> str:
    """The fixed SELECT for one allowlisted table."""
    if dataset not in DMS_TABLES:
        raise ValueError(f"{dataset!r} is not an allowlisted DMS table")
    spec = DATASETS[dataset]
    assert spec.source_system == DMS and spec.key
    columns = ", ".join(spec.fields)
    return f"SELECT {columns} FROM {spec.name} ORDER BY {spec.key}"


def _text(value: Any) -> Any:
    # Some connector settings return VARCHAR or TEXT as bytes.
    if isinstance(value, bytes | bytearray):
        return value.decode("utf-8")
    return value


def _rows_to_table(
    rows: Sequence[Sequence[Any]], schema: pa.Schema, dataset: str
) -> pa.Table:
    columns: list[list[Any]] = [[] for _ in schema]
    for row in rows:
        if len(row) != len(schema):
            raise ExtractionError(f"{dataset}: unexpected column count from MySQL")
        for index, value in enumerate(row):
            columns[index].append(_text(value))
    arrays = []
    for arrow_field, values in zip(schema, columns, strict=True):
        if pa.types.is_timestamp(arrow_field.type):
            for value in values:
                if isinstance(value, datetime) and value.tzinfo is not None:
                    raise ExtractionError(
                        f"{dataset}.{arrow_field.name}: expected naive UTC DATETIME"
                    )
        try:
            # Naive datetimes are read as UTC wall-clock values, unchanged.
            array = pa.array(values, type=arrow_field.type)
        except (pa.ArrowInvalid, pa.ArrowTypeError, OverflowError):
            raise ExtractionError(
                f"{dataset}.{arrow_field.name}: value does not match the "
                f"{arrow_field.type} contract type"
            ) from None
        if not arrow_field.nullable and array.null_count:
            raise ExtractionError(f"{dataset}.{arrow_field.name}: unexpected NULL")
        arrays.append(array)
    return pa.Table.from_arrays(arrays, schema=schema)


def _fetch_chunks(cursor: Any, chunk_size: int) -> Iterator[list[Sequence[Any]]]:
    while True:
        rows = cursor.fetchmany(chunk_size)
        if not rows:
            return
        yield rows


def _extract_table(
    connection: Any, dataset: str, target: Path, chunk_size: int
) -> TableExtract:
    spec = DATASETS[dataset]
    assert spec.arrow_schema is not None
    result = TableExtract(dataset, target, 0, "")
    cursor = connection.cursor(buffered=False)
    try:
        cursor.execute(select_statement(dataset))
        with pq.ParquetWriter(target, spec.arrow_schema) as writer:
            for rows in _fetch_chunks(cursor, chunk_size):
                table = _rows_to_table(rows, spec.arrow_schema, dataset)
                writer.write_table(table, row_group_size=chunk_size)
                result.row_count += table.num_rows
                result.document_ids.update(table.column("document_id").to_pylist())
                if dataset == "documents":
                    result.department_ids.update(
                        table.column("department_id").to_pylist()
                    )
                    result.owner_ids.update(
                        owner
                        for owner in table.column("owner_id").to_pylist()
                        if owner is not None
                    )
    finally:
        cursor.close()
    result.sha256 = file_sha256(target)
    return result


def extract_dms(
    settings: MySQLSettings,
    connect: Callable[..., Any],
    datasets: Sequence[str],
    staging_dir: Path,
    chunk_size: int,
) -> dict[str, TableExtract]:
    """Extract the requested DMS tables from one consistent read-only snapshot."""
    if not 1 <= chunk_size <= MAX_CHUNK_SIZE:
        raise ValueError(f"chunk_size must be between 1 and {MAX_CHUNK_SIZE}")
    for dataset in datasets:
        select_statement(dataset)  # refuse anything not allowlisted before connecting

    connection = connect(
        host=settings.host,
        port=settings.port,
        user=settings.user,
        password=settings.password,
        database=settings.database,
        autocommit=False,
        time_zone="+00:00",
        connection_timeout=CONNECTION_TIMEOUT_SECONDS,
    )
    try:
        cursor = connection.cursor()
        try:
            cursor.execute("SELECT DATABASE()")
            row = cursor.fetchone()
        finally:
            cursor.close()
        connected = _text(row[0]) if row else None
        if connected != settings.database:
            raise ExtractionError(
                "Connected to an unexpected MySQL database; nothing was extracted"
            )
        connection.start_transaction(
            consistent_snapshot=True,
            isolation_level="REPEATABLE READ",
            readonly=True,
        )
        results = {}
        for dataset in datasets:
            target = staging_dir / DATASETS[dataset].file_name
            results[dataset] = _extract_table(connection, dataset, target, chunk_size)
        return results
    finally:
        # Nothing was changed; rolling back just ends the read-only snapshot.
        try:
            connection.rollback()
        finally:
            connection.close()
