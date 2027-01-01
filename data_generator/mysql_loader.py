"""Explicit loading of generated DMS fixtures into the local MySQL database.

Run only on purpose, after generation::

    python -m data_generator.mysql_loader --profile small --dry-run
    python -m data_generator.mysql_loader --profile small

Safety rules:

* Connection settings come from config.settings (environment or ``.env``).
  The host must be a loopback address and the database one of the allowlisted
  local databases in ``ALLOWED_DATABASES``, each with the profiles it may hold:

  - ``document_management_db`` (default): any profile.
  - ``document_management_small_db``: the small profile only. It lets the
    six-dataset small fixture live beside the demo rows without touching
    them. Select it with ``MYSQL_DATABASE=document_management_small_db``.

  After connecting, ``SELECT DATABASE()`` must name the same database.
  Credentials are never printed.
* The fixture's files must match the SHA-256 checksums in its
  ``generation_summary.json``, and the summary must name the requested
  profile. That prevents loading edited files or mixing profiles.
* Everything runs in one explicit transaction: documents first, then
  document_versions. Any error rolls the whole load back.
* Each fixture row is classified against the database as inserted (absent),
  unchanged (identical row present) or conflicting (same key, different
  values). Existing rows that are not part of the fixture are counted too.
  Any conflict or unrelated existing row rolls the load back, so business
  rows are never overwritten and profiles are never mixed. Reloading an
  identical fixture inserts nothing.
* No UPDATE, DELETE, TRUNCATE, DROP or DDL is ever issued.

Only ``clean`` and ``faulty`` variants can be loaded. ``test_extracts`` hold
rows that MySQL constraints reject and are never loaded.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

from config.settings import (
    DEFAULT_MYSQL_DATABASE,
    SMALL_PROFILE_MYSQL_DATABASE,
    ConfigurationError,
    MySQLSettings,
    get_mysql_settings,
)
from data_generator.cli import DEFAULT_OUTPUT_DIR
from data_generator.common import parse_timestamp
from data_generator.dms import DOCUMENT_FIELDS, VERSION_FIELDS
from data_generator.writer import (
    CLEAN_DIR,
    FAULTY_DIR,
    SUMMARY_FILE,
    dataset_path,
    file_sha256,
)

LOCAL_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
EXPECTED_DATABASE = DEFAULT_MYSQL_DATABASE
SMALL_PROFILE_DATABASE = SMALL_PROFILE_MYSQL_DATABASE
# The only databases the loader writes to, and the profiles each may hold.
# No other name is ever accepted, so MYSQL_DATABASE cannot point elsewhere.
ALLOWED_DATABASES: dict[str, frozenset[str]] = {
    EXPECTED_DATABASE: frozenset({"demo", "small", "scale"}),
    SMALL_PROFILE_DATABASE: frozenset({"small"}),
}
LOADABLE_VARIANTS = (CLEAN_DIR, FAULTY_DIR)
DEFAULT_BATCH_SIZE = 1000
MAX_CONFLICT_SAMPLES = 10


@dataclass(frozen=True)
class TableSpec:
    """An allowlisted table: only these names are ever put into SQL text."""

    table: str
    key: str
    columns: tuple[str, ...]
    timestamp_columns: frozenset[str]
    date_columns: frozenset[str] = frozenset()


# Parents before children: versions need their documents (foreign key).
TABLES = (
    TableSpec(
        "documents",
        "document_id",
        DOCUMENT_FIELDS,
        frozenset({"created_date", "updated_date"}),
        frozenset({"expiry_date"}),
    ),
    TableSpec(
        "document_versions",
        "version_id",
        VERSION_FIELDS,
        frozenset({"modified_date"}),
    ),
)


class LoadRefusedError(RuntimeError):
    """The load was refused or rolled back; nothing was committed."""


@dataclass
class TableResult:
    table: str
    existing_before: int = 0
    inserted: int = 0
    unchanged: int = 0
    conflicting: int = 0
    conflict_samples: list[str] = field(default_factory=list)

    @property
    def existing_other(self) -> int:
        """Rows already in the table that are not part of this fixture."""
        return self.existing_before - self.unchanged - self.conflicting


@dataclass
class LoadReport:
    profile: str
    variant: str
    dry_run: bool
    committed: bool = False
    tables: list[TableResult] = field(default_factory=list)

    def lines(self) -> list[str]:
        mode = (
            "dry run, rolled back"
            if self.dry_run
            else ("committed" if self.committed else "rolled back")
        )
        lines = [f"Profile {self.profile}, variant {self.variant}: {mode}"]
        for result in self.tables:
            lines.append(
                f"  {result.table}: inserted={result.inserted} "
                f"unchanged={result.unchanged} conflicting={result.conflicting} "
                f"existing_other={result.existing_other}"
            )
            for sample in result.conflict_samples:
                lines.append(f"    conflict: {sample}")
        return lines


def check_safe_settings(settings: MySQLSettings, profile: str) -> None:
    """Refuse a remote host, an unlisted database or a profile it may not hold."""
    if settings.host not in LOCAL_HOSTS:
        raise LoadRefusedError("MYSQL_HOST must be a local loopback address")
    allowed_profiles = ALLOWED_DATABASES.get(settings.database)
    if allowed_profiles is None:
        names = " or ".join(repr(name) for name in ALLOWED_DATABASES)
        raise LoadRefusedError(f"MYSQL_DATABASE must be {names}")
    if profile not in allowed_profiles:
        raise LoadRefusedError(
            f"Database {settings.database!r} accepts only the "
            f"{', '.join(sorted(allowed_profiles))} profile, not {profile!r}"
        )


def verify_fixture(profile_dir: Path, profile: str, variant: str) -> dict[str, Path]:
    """Check summary, profile and checksums. Returns table -> file path."""
    if variant not in LOADABLE_VARIANTS:
        raise LoadRefusedError(f"variant must be one of {LOADABLE_VARIANTS}")
    summary_path = profile_dir / SUMMARY_FILE
    if not summary_path.is_file():
        raise LoadRefusedError(f"{summary_path} not found: generate the profile first")
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    if summary.get("profile") != profile:
        raise LoadRefusedError(
            f"{profile_dir} holds profile {summary.get('profile')!r}, not {profile!r}"
        )
    checksums = {entry["path"]: entry["sha256"] for entry in summary["files"]}
    paths: dict[str, Path] = {}
    for spec in TABLES:
        path = dataset_path(profile_dir / variant, spec.table)
        relative = path.relative_to(profile_dir).as_posix()
        if relative not in checksums:
            continue  # the demo has no document_versions
        if not path.is_file() or file_sha256(path) != checksums[relative]:
            raise LoadRefusedError(f"{relative} does not match its recorded checksum")
        paths[spec.table] = path
    if "documents" not in paths:
        raise LoadRefusedError(f"No documents file for variant {variant!r}")
    return paths


def to_database_row(spec: TableSpec, row: dict[str, Any]) -> tuple[Any, ...]:
    """Convert one JSON row to the Python values MySQL Connector returns."""
    values = []
    for column in spec.columns:
        value = row[column]
        if value is not None and column in spec.timestamp_columns:
            value = parse_timestamp(value)  # naive UTC, as stored in DATETIME(6)
        elif value is not None and column in spec.date_columns:
            value = date.fromisoformat(value)
        values.append(value)
    return tuple(values)


def _normalize(value: Any) -> Any:
    return value.decode("utf-8") if isinstance(value, bytes | bytearray) else value


def read_batches(
    path: Path, spec: TableSpec, batch_size: int
) -> Iterator[list[tuple[Any, ...]]]:
    batch: list[tuple[Any, ...]] = []
    with path.open(encoding="utf-8") as file:
        for line in file:
            batch.append(to_database_row(spec, json.loads(line)))
            if len(batch) == batch_size:
                yield batch
                batch = []
    if batch:
        yield batch


def _load_table(
    cursor: Any, spec: TableSpec, path: Path, batch_size: int
) -> TableResult:
    result = TableResult(spec.table)
    columns = ", ".join(spec.columns)
    key_position = spec.columns.index(spec.key)
    cursor.execute(f"SELECT COUNT(*) FROM {spec.table}")
    (result.existing_before,) = cursor.fetchone()

    insert_sql = (
        f"INSERT INTO {spec.table} ({columns}) "
        f"VALUES ({', '.join(['%s'] * len(spec.columns))})"
    )
    for batch in read_batches(path, spec, batch_size):
        keys = [row[key_position] for row in batch]
        placeholders = ", ".join(["%s"] * len(keys))
        cursor.execute(
            f"SELECT {columns} FROM {spec.table} WHERE {spec.key} IN ({placeholders})",
            keys,
        )
        existing = {
            _normalize(row[key_position]): tuple(_normalize(v) for v in row)
            for row in cursor.fetchall()
        }
        new_rows = []
        for row in batch:
            stored = existing.get(row[key_position])
            if stored is None:
                new_rows.append(row)
            elif stored == row:
                result.unchanged += 1
            else:
                result.conflicting += 1
                if len(result.conflict_samples) < MAX_CONFLICT_SAMPLES:
                    changed = [
                        column
                        for column, old, new in zip(
                            spec.columns, stored, row, strict=True
                        )
                        if old != new
                    ]
                    result.conflict_samples.append(
                        f"{row[key_position]} differs in {', '.join(changed)}"
                    )
        if new_rows and result.conflicting == 0:
            cursor.executemany(insert_sql, new_rows)
            result.inserted += len(new_rows)
    return result


def load_fixture(
    profile_dir: Path,
    profile: str,
    variant: str,
    settings: MySQLSettings,
    connect: Callable[..., Any],
    batch_size: int = DEFAULT_BATCH_SIZE,
    dry_run: bool = False,
) -> LoadReport:
    """Load one verified fixture in a single transaction. See module docstring."""
    if batch_size < 1:
        raise ValueError("batch_size must be at least 1")
    check_safe_settings(settings, profile)
    paths = verify_fixture(profile_dir, profile, variant)
    report = LoadReport(profile, variant, dry_run)

    connection = connect(
        host=settings.host,
        port=settings.port,
        user=settings.user,
        password=settings.password,
        database=settings.database,
        autocommit=False,
        time_zone="+00:00",
        connection_timeout=10,
    )
    try:
        if connection.autocommit:
            raise LoadRefusedError("Refusing to load: autocommit is enabled")
        cursor = connection.cursor()
        try:
            cursor.execute("SELECT DATABASE()")
            (database,) = cursor.fetchone()
            # The server must confirm the database that was allowlisted above.
            if _normalize(database) != settings.database:
                raise LoadRefusedError("Connected to an unexpected database")
            connection.start_transaction()
            for spec in TABLES:
                if spec.table in paths:
                    report.tables.append(
                        _load_table(cursor, spec, paths[spec.table], batch_size)
                    )
        finally:
            cursor.close()

        problems = [
            f"{r.table}: {r.conflicting} conflicting, {r.existing_other} unrelated"
            for r in report.tables
            if r.conflicting or r.existing_other
        ]
        if problems:
            connection.rollback()
            raise LoadRefusedError(
                "Existing rows conflict with this fixture or belong to another one; "
                "rolled back, nothing changed:\n  "
                + "\n  ".join(problems + report.lines())
            )
        if dry_run:
            connection.rollback()
        else:
            connection.commit()
            report.committed = True
        return report
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m data_generator.mysql_loader",
        description="Load a generated DMS fixture into local MySQL (explicit step).",
    )
    parser.add_argument("--profile", required=True, choices=("demo", "small", "scale"))
    parser.add_argument("--variant", choices=LOADABLE_VARIANTS, default=CLEAN_DIR)
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help="parent folder of the profile folder (default: data/generated)",
    )
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="classify and insert inside the transaction, then roll back",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    import mysql.connector  # only this explicit command needs the connector

    try:
        settings = get_mysql_settings()
        report = load_fixture(
            args.input_dir / args.profile,
            args.profile,
            args.variant,
            settings,
            mysql.connector.connect,
            batch_size=args.batch_size,
            dry_run=args.dry_run,
        )
    except (ConfigurationError, LoadRefusedError, ValueError) as error:
        print(f"Load refused: {error}", file=sys.stderr)
        return 1
    except mysql.connector.Error as error:
        # errno and message only; connection settings are never printed.
        print(f"MySQL error {error.errno}: {error.msg}; rolled back", file=sys.stderr)
        return 1
    print("\n".join(report.lines()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
