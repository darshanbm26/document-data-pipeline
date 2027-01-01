"""Opt-in integration tests for the DMS MySQL schema (task T2).

These tests check the live ``documents`` and ``document_versions`` tables
created by ``database/001_create_documents.sql`` and
``database/002_create_document_versions.sql``.

They are skipped unless ``RUN_MYSQL_INTEGRATION=1`` is set, so the default
``pytest`` run and CI need no MySQL server or credentials. Nothing connects to
MySQL or reads ``.env`` during test collection: settings are loaded and
connections are opened only inside fixtures of enabled tests.

Safety rules:

* Settings come from ``config.settings.get_mysql_settings()``. The host must be
  a loopback address and the database must be ``document_management_db``.
* Every connection runs with autocommit disabled and checks ``DATABASE()``.
* The live schema is compared with the contract below before any write test
  runs. Any drift fails the write tests with a list of the differences.
* Write tests use synthetic IDs with random suffixes inside one explicit
  transaction per test, on their own connection, and always roll back.
  Nothing is committed, deleted, truncated or dropped, and no DDL is executed.
* The tests never assume the tables are empty, so they keep working after T3
  loads data.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import mysql.connector
import pytest
from mysql.connector import errorcode
from mysql.connector.abstracts import MySQLConnectionAbstract, MySQLCursorAbstract

from config.settings import (
    DEFAULT_MYSQL_DATABASE,
    ConfigurationError,
    MySQLSettings,
    get_mysql_settings,
)

OPT_IN_VARIABLE = "RUN_MYSQL_INTEGRATION"

pytestmark = [
    pytest.mark.mysql_integration,
    # Read from the OS environment only, never from .env, so collection stays
    # free of file reads and connections.
    pytest.mark.skipif(
        os.environ.get(OPT_IN_VARIABLE) != "1",
        reason=f"MySQL integration tests are opt-in; set {OPT_IN_VARIABLE}=1",
    ),
]

# ---------------------------------------------------------------------------
# Expected schema contract (database/001 and 002, architecture section 12)
# ---------------------------------------------------------------------------

EXPECTED_DATABASE = DEFAULT_MYSQL_DATABASE
LOCAL_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
TABLES = ("documents", "document_versions")

EXPECTED_ENGINE = "InnoDB"
EXPECTED_CHARACTER_SET = "utf8mb4"
EXPECTED_COLLATION = "utf8mb4_0900_ai_ci"


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    # As information_schema.COLUMNS.COLUMN_TYPE reports it in MySQL 8.0.
    column_type: str
    nullable: bool


@dataclass(frozen=True)
class ForeignKeySpec:
    columns: tuple[str, ...]
    referenced_table: str
    referenced_columns: tuple[str, ...]
    delete_rule: str
    update_rule: str


EXPECTED_COLUMNS: dict[str, tuple[ColumnSpec, ...]] = {
    "documents": (
        ColumnSpec("document_id", "varchar(20)", nullable=False),
        ColumnSpec("document_name", "varchar(255)", nullable=False),
        ColumnSpec("document_type", "varchar(50)", nullable=False),
        ColumnSpec("department_id", "varchar(20)", nullable=False),
        ColumnSpec("owner_id", "varchar(20)", nullable=True),
        ColumnSpec("created_date", "datetime(6)", nullable=False),
        ColumnSpec("updated_date", "datetime(6)", nullable=False),
        ColumnSpec("expiry_date", "date", nullable=True),
        ColumnSpec("document_status", "varchar(50)", nullable=False),
        ColumnSpec("current_version", "int", nullable=False),
        ColumnSpec("file_format", "varchar(50)", nullable=False),
        ColumnSpec("file_size_kb", "bigint", nullable=False),
    ),
    "document_versions": (
        ColumnSpec("version_id", "varchar(20)", nullable=False),
        ColumnSpec("document_id", "varchar(20)", nullable=False),
        ColumnSpec("version_number", "int", nullable=False),
        ColumnSpec("modified_by", "varchar(20)", nullable=False),
        ColumnSpec("modified_date", "datetime(6)", nullable=False),
        ColumnSpec("file_size_kb", "bigint", nullable=False),
        ColumnSpec("change_description", "text", nullable=True),
    ),
}

# Index name -> (is unique, columns in index order). This is the complete set:
# any other index, such as a redundant one on document_id, counts as drift.
EXPECTED_INDEXES: dict[str, dict[str, tuple[bool, tuple[str, ...]]]] = {
    "documents": {
        "PRIMARY": (True, ("document_id",)),
        "ix_documents_updated_date_document_id": (
            False,
            ("updated_date", "document_id"),
        ),
    },
    "document_versions": {
        "PRIMARY": (True, ("version_id",)),
        "uq_document_versions_document_id_version_number": (
            True,
            ("document_id", "version_number"),
        ),
        "ix_document_versions_modified_date_version_id": (
            False,
            ("modified_date", "version_id"),
        ),
    },
}
PRIMARY_KEY = "PRIMARY"
UNIQUE_VERSION_PAIR = "uq_document_versions_document_id_version_number"
EXTRACTION_INDEXES = {
    "documents": "ix_documents_updated_date_document_id",
    "document_versions": "ix_document_versions_modified_date_version_id",
}

VERSION_FOREIGN_KEY = "fk_document_versions_document_id"
# MySQL reports a missing parent row with either error code (see
# test_version_for_missing_document_rejected). Both use SQLSTATE 23000.
FOREIGN_KEY_PARENT_MISSING_ERRNOS = frozenset(
    {errorcode.ER_NO_REFERENCED_ROW, errorcode.ER_NO_REFERENCED_ROW_2}
)
INTEGRITY_SQLSTATE = "23000"
FOREIGN_KEY_FAILURE_TEXT = "a foreign key constraint fails"
EXPECTED_FOREIGN_KEYS: dict[str, dict[str, ForeignKeySpec]] = {
    "documents": {},
    "document_versions": {
        VERSION_FOREIGN_KEY: ForeignKeySpec(
            columns=("document_id",),
            referenced_table="documents",
            referenced_columns=("document_id",),
            delete_rule="RESTRICT",
            update_rule="RESTRICT",
        ),
    },
}

# Constraint name -> normalized expression (see normalize_check_clause).
CHECK_CURRENT_VERSION = "ck_documents_current_version_positive"
CHECK_DOCUMENT_SIZE = "ck_documents_file_size_kb_nonnegative"
CHECK_VERSION_NUMBER = "ck_document_versions_version_number_positive"
CHECK_VERSION_SIZE = "ck_document_versions_file_size_kb_nonnegative"
EXPECTED_CHECKS: dict[str, dict[str, str]] = {
    "documents": {
        CHECK_CURRENT_VERSION: "current_version>0",
        CHECK_DOCUMENT_SIZE: "file_size_kb>=0",
    },
    "document_versions": {
        CHECK_VERSION_NUMBER: "version_number>0",
        CHECK_VERSION_SIZE: "file_size_kb>=0",
    },
}

# ---------------------------------------------------------------------------
# Reading live metadata
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SchemaMetadata:
    """Live schema facts read from information_schema in one pass."""

    database: str | None
    # table -> {"engine", "character_set", "collation"}
    tables: dict[str, dict[str, str | None]]
    # table -> column rows in ordinal order
    columns: dict[str, list[dict[str, Any]]]
    # table -> index name -> (is unique, columns in order)
    indexes: dict[str, dict[str, tuple[bool, tuple[str, ...]]]]
    # table -> constraint name -> ForeignKeySpec
    foreign_keys: dict[str, dict[str, ForeignKeySpec]]
    # table -> constraint name -> (normalized expression, enforced)
    checks: dict[str, dict[str, tuple[str, str]]]


def as_text(value: Any) -> Any:
    """Decode bytes that some connector versions return for metadata columns."""
    if isinstance(value, bytes | bytearray):
        return value.decode("utf-8")
    return value


def normalize_check_clause(clause: str) -> str:
    """Drop backticks, spaces and parentheses.

    MySQL stores ``(`file_size_kb` >= 0)``, which becomes ``file_size_kb>=0``.
    """
    for character in "` ()":
        clause = clause.replace(character, "")
    return clause.lower()


def fetch_rows(cursor: MySQLCursorAbstract, sql: str) -> list[dict[str, Any]]:
    """Run a metadata query restricted to the two DMS tables."""
    cursor.execute(sql, TABLES)
    return [
        {key: as_text(value) for key, value in row.items()} for row in cursor.fetchall()
    ]


def read_schema_metadata(cursor: MySQLCursorAbstract) -> SchemaMetadata:
    """Read tables, columns, indexes, foreign keys and checks (read-only)."""
    cursor.execute("SELECT DATABASE() AS database_name")
    database = as_text(cursor.fetchone()["database_name"])

    tables = {
        row["table_name"]: row
        for row in fetch_rows(
            cursor,
            """
            SELECT t.TABLE_NAME AS table_name, t.ENGINE AS engine,
                   ccsa.CHARACTER_SET_NAME AS character_set,
                   t.TABLE_COLLATION AS collation
            FROM information_schema.TABLES AS t
            LEFT JOIN information_schema.COLLATION_CHARACTER_SET_APPLICABILITY AS ccsa
                ON ccsa.COLLATION_NAME = t.TABLE_COLLATION
            WHERE t.TABLE_SCHEMA = DATABASE() AND t.TABLE_NAME IN (%s, %s)
            """,
        )
    }

    columns: dict[str, list[dict[str, Any]]] = {table: [] for table in TABLES}
    for row in fetch_rows(
        cursor,
        """
        SELECT TABLE_NAME AS table_name, COLUMN_NAME AS column_name,
               ORDINAL_POSITION AS ordinal_position, COLUMN_TYPE AS column_type,
               IS_NULLABLE AS is_nullable, DATETIME_PRECISION AS datetime_precision,
               CHARACTER_SET_NAME AS character_set, COLLATION_NAME AS collation,
               EXTRA AS extra
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN (%s, %s)
        ORDER BY TABLE_NAME, ORDINAL_POSITION
        """,
    ):
        columns[row["table_name"]].append(row)

    index_columns: dict[str, dict[str, list[str]]] = {table: {} for table in TABLES}
    index_unique: dict[str, dict[str, bool]] = {table: {} for table in TABLES}
    for row in fetch_rows(
        cursor,
        """
        SELECT TABLE_NAME AS table_name, INDEX_NAME AS index_name,
               NON_UNIQUE AS non_unique, COLUMN_NAME AS column_name
        FROM information_schema.STATISTICS
        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN (%s, %s)
        ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX
        """,
    ):
        table, name = row["table_name"], row["index_name"]
        index_columns[table].setdefault(name, []).append(row["column_name"])
        index_unique[table][name] = int(row["non_unique"]) == 0
    indexes = {
        table: {
            name: (index_unique[table][name], tuple(cols))
            for name, cols in index_columns[table].items()
        }
        for table in TABLES
    }

    fk_rows: dict[str, dict[str, list[dict[str, Any]]]] = {t: {} for t in TABLES}
    for row in fetch_rows(
        cursor,
        """
        SELECT rc.TABLE_NAME AS table_name, rc.CONSTRAINT_NAME AS constraint_name,
               kcu.COLUMN_NAME AS column_name,
               rc.REFERENCED_TABLE_NAME AS referenced_table,
               kcu.REFERENCED_COLUMN_NAME AS referenced_column,
               rc.DELETE_RULE AS delete_rule, rc.UPDATE_RULE AS update_rule
        FROM information_schema.REFERENTIAL_CONSTRAINTS AS rc
        JOIN information_schema.KEY_COLUMN_USAGE AS kcu
            ON kcu.CONSTRAINT_SCHEMA = rc.CONSTRAINT_SCHEMA
           AND kcu.CONSTRAINT_NAME = rc.CONSTRAINT_NAME
           AND kcu.TABLE_NAME = rc.TABLE_NAME
        WHERE rc.CONSTRAINT_SCHEMA = DATABASE() AND rc.TABLE_NAME IN (%s, %s)
        ORDER BY rc.TABLE_NAME, rc.CONSTRAINT_NAME, kcu.ORDINAL_POSITION
        """,
    ):
        fk_rows[row["table_name"]].setdefault(row["constraint_name"], []).append(row)
    foreign_keys = {
        table: {
            name: ForeignKeySpec(
                columns=tuple(r["column_name"] for r in rows),
                referenced_table=rows[0]["referenced_table"],
                referenced_columns=tuple(r["referenced_column"] for r in rows),
                delete_rule=rows[0]["delete_rule"],
                update_rule=rows[0]["update_rule"],
            )
            for name, rows in fk_rows[table].items()
        }
        for table in TABLES
    }

    checks: dict[str, dict[str, tuple[str, str]]] = {table: {} for table in TABLES}
    for row in fetch_rows(
        cursor,
        """
        SELECT tc.TABLE_NAME AS table_name, tc.CONSTRAINT_NAME AS constraint_name,
               cc.CHECK_CLAUSE AS check_clause, tc.ENFORCED AS enforced
        FROM information_schema.TABLE_CONSTRAINTS AS tc
        JOIN information_schema.CHECK_CONSTRAINTS AS cc
            ON cc.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA
           AND cc.CONSTRAINT_NAME = tc.CONSTRAINT_NAME
        WHERE tc.TABLE_SCHEMA = DATABASE() AND tc.TABLE_NAME IN (%s, %s)
          AND tc.CONSTRAINT_TYPE = 'CHECK'
        """,
    ):
        checks[row["table_name"]][row["constraint_name"]] = (
            normalize_check_clause(row["check_clause"]),
            row["enforced"],
        )

    return SchemaMetadata(database, tables, columns, indexes, foreign_keys, checks)


# ---------------------------------------------------------------------------
# Comparing live metadata with the contract
#
# Each function returns human-readable differences naming the table and the
# column, index or constraint. An empty list means the object matches.
# ---------------------------------------------------------------------------


def missing_table(metadata: SchemaMetadata, table: str) -> list[str]:
    if table in metadata.tables:
        return []
    return [f"{table}: table does not exist in database {metadata.database!r}"]


def table_setting_differences(metadata: SchemaMetadata, table: str) -> list[str]:
    if missing := missing_table(metadata, table):
        return missing
    actual = metadata.tables[table]
    expected = {
        "engine": EXPECTED_ENGINE,
        "character_set": EXPECTED_CHARACTER_SET,
        "collation": EXPECTED_COLLATION,
    }
    return [
        f"{table}: {setting} is {actual[setting]!r}, expected {value!r}"
        for setting, value in expected.items()
        if actual[setting] != value
    ]


def column_differences(metadata: SchemaMetadata, table: str) -> list[str]:
    """Compare column names, order, types, precision and character settings."""
    if missing := missing_table(metadata, table):
        return missing
    expected = EXPECTED_COLUMNS[table]
    actual = {row["column_name"]: row for row in metadata.columns[table]}
    differences = [
        f"{table}.{name}: unexpected column"
        for name in actual
        if name not in {spec.name for spec in expected}
    ]
    for position, spec in enumerate(expected, start=1):
        row = actual.get(spec.name)
        where = f"{table}.{spec.name}"
        if row is None:
            differences.append(f"{where}: column is missing")
            continue
        if row["ordinal_position"] != position:
            differences.append(
                f"{where}: position {row['ordinal_position']}, expected {position}"
            )
        if row["column_type"] != spec.column_type:
            differences.append(
                f"{where}: type {row['column_type']!r}, expected {spec.column_type!r}"
            )
        if spec.column_type == "datetime(6)" and row["datetime_precision"] != 6:
            differences.append(
                f"{where}: datetime precision {row['datetime_precision']}, expected 6"
            )
        is_text = spec.column_type.startswith(("varchar", "text"))
        expected_charset = EXPECTED_CHARACTER_SET if is_text else None
        expected_collation = EXPECTED_COLLATION if is_text else None
        if (row["character_set"], row["collation"]) != (
            expected_charset,
            expected_collation,
        ):
            differences.append(
                f"{where}: character set/collation "
                f"{row['character_set']}/{row['collation']}, "
                f"expected {expected_charset}/{expected_collation}"
            )
        # Rules out AUTO_INCREMENT, generated columns and automatic defaults.
        if row["extra"]:
            differences.append(f"{where}: unexpected attribute {row['extra']!r}")
    return differences


def nullability_differences(metadata: SchemaMetadata, table: str) -> list[str]:
    if missing := missing_table(metadata, table):
        return missing
    actual = {row["column_name"]: row["is_nullable"] for row in metadata.columns[table]}
    differences = []
    for spec in EXPECTED_COLUMNS[table]:
        expected = "YES" if spec.nullable else "NO"
        if spec.name in actual and actual[spec.name] != expected:
            differences.append(
                f"{table}.{spec.name}: IS_NULLABLE is {actual[spec.name]!r}, "
                f"expected {expected!r}"
            )
    return differences


def index_differences(metadata: SchemaMetadata, table: str, index: str) -> list[str]:
    """Compare one expected index: existence, uniqueness and column order."""
    if missing := missing_table(metadata, table):
        return missing
    expected_unique, expected_columns = EXPECTED_INDEXES[table][index]
    actual = metadata.indexes[table].get(index)
    if actual is None:
        return [f"{table}: index {index} is missing"]
    actual_unique, actual_columns = actual
    differences = []
    if actual_columns != expected_columns:
        differences.append(
            f"{table}: index {index} has columns {actual_columns}, "
            f"expected {expected_columns}"
        )
    if actual_unique != expected_unique:
        kind = "unique" if expected_unique else "non-unique"
        differences.append(f"{table}: index {index} must be {kind}")
    return differences


def unexpected_index_differences(metadata: SchemaMetadata, table: str) -> list[str]:
    if missing := missing_table(metadata, table):
        return missing
    return [
        f"{table}: unexpected index {name} on {columns}"
        for name, (_, columns) in metadata.indexes[table].items()
        if name not in EXPECTED_INDEXES[table]
    ]


def foreign_key_differences(metadata: SchemaMetadata, table: str) -> list[str]:
    if missing := missing_table(metadata, table):
        return missing
    expected = EXPECTED_FOREIGN_KEYS[table]
    actual = metadata.foreign_keys[table]
    differences = [
        f"{table}: unexpected foreign key {name}"
        for name in actual
        if name not in expected
    ]
    for name, spec in expected.items():
        if name not in actual:
            differences.append(f"{table}: foreign key {name} is missing")
        elif actual[name] != spec:
            differences.append(
                f"{table}: foreign key {name} is {actual[name]}, expected {spec}"
            )
    return differences


def check_differences(metadata: SchemaMetadata, table: str) -> list[str]:
    if missing := missing_table(metadata, table):
        return missing
    expected = EXPECTED_CHECKS[table]
    actual = metadata.checks[table]
    differences = [
        f"{table}: unexpected CHECK constraint {name}"
        for name in actual
        if name not in expected
    ]
    for name, expression in expected.items():
        if name not in actual:
            differences.append(f"{table}: CHECK constraint {name} is missing")
            continue
        actual_expression, enforced = actual[name]
        if actual_expression != expression:
            differences.append(
                f"{table}: CHECK constraint {name} is {actual_expression!r}, "
                f"expected {expression!r}"
            )
        if enforced != "YES":
            differences.append(f"{table}: CHECK constraint {name} is not enforced")
    return differences


def all_schema_differences(metadata: SchemaMetadata) -> list[str]:
    differences: list[str] = []
    for table in TABLES:
        if missing := missing_table(metadata, table):
            differences.extend(missing)
            continue
        differences.extend(table_setting_differences(metadata, table))
        differences.extend(column_differences(metadata, table))
        differences.extend(nullability_differences(metadata, table))
        for index in EXPECTED_INDEXES[table]:
            differences.extend(index_differences(metadata, table, index))
        differences.extend(unexpected_index_differences(metadata, table))
        differences.extend(foreign_key_differences(metadata, table))
        differences.extend(check_differences(metadata, table))
    return differences


def format_differences(differences: list[str]) -> str:
    return "\n".join(f"  - {difference}" for difference in differences)


# ---------------------------------------------------------------------------
# Connections and fixtures
# ---------------------------------------------------------------------------


@contextmanager
def open_connection(settings: MySQLSettings) -> Iterator[MySQLConnectionAbstract]:
    """Open a safety-checked connection that is always rolled back and closed."""
    connection = mysql.connector.connect(
        host=settings.host,
        port=settings.port,
        user=settings.user,
        password=settings.password,
        database=settings.database,
        autocommit=False,
        time_zone="+00:00",  # UTC session, matching the project convention
        connection_timeout=10,
    )
    try:
        if connection.autocommit:
            pytest.fail("Refusing to continue: autocommit is enabled", pytrace=False)
        cursor = connection.cursor()
        try:
            cursor.execute("SELECT DATABASE()")
            (database,) = cursor.fetchone()
        finally:
            cursor.close()
        if as_text(database) != EXPECTED_DATABASE:
            pytest.fail(
                f"Refusing to continue: connected to database {database!r}, "
                f"expected {EXPECTED_DATABASE!r}",
                pytrace=False,
            )
        yield connection
    finally:
        # Nothing in this module commits, so rollback discards any test rows.
        try:
            connection.rollback()
        finally:
            connection.close()


@pytest.fixture(scope="session")
def mysql_settings() -> MySQLSettings:
    """Load validated settings and refuse anything but the local project database."""
    try:
        settings = get_mysql_settings()
    except ConfigurationError as error:
        pytest.fail(f"MySQL configuration is invalid: {error}", pytrace=False)
    if settings.host not in LOCAL_HOSTS:
        pytest.fail(
            f"Refusing to run: MYSQL_HOST must be a local loopback host "
            f"({', '.join(sorted(LOCAL_HOSTS))})",
            pytrace=False,
        )
    if settings.database != EXPECTED_DATABASE:
        pytest.fail(
            f"Refusing to run: MYSQL_DATABASE must be {EXPECTED_DATABASE!r}",
            pytrace=False,
        )
    return settings


@pytest.fixture(scope="session")
def schema_metadata(mysql_settings: MySQLSettings) -> SchemaMetadata:
    """Read the live schema once per test session (read-only)."""
    with open_connection(mysql_settings) as connection:
        cursor = connection.cursor(dictionary=True)
        try:
            return read_schema_metadata(cursor)
        finally:
            cursor.close()


@pytest.fixture(scope="session")
def verified_schema(schema_metadata: SchemaMetadata) -> None:
    """Block every write test unless the live schema matches the contract."""
    differences = all_schema_differences(schema_metadata)
    if differences:
        pytest.fail(
            "Schema drift detected, so no write test was run. Review and fix the "
            "schema by hand; never drop a populated table:\n"
            + format_differences(differences),
            pytrace=False,
        )


@pytest.fixture
def cursor(
    mysql_settings: MySQLSettings, verified_schema: None
) -> Iterator[MySQLCursorAbstract]:
    """Cursor in an explicit transaction on its own connection, always rolled back."""
    with open_connection(mysql_settings) as connection:
        connection.start_transaction()
        test_cursor = connection.cursor(dictionary=True)
        try:
            yield test_cursor
        finally:
            test_cursor.close()
    # open_connection has rolled back and closed the connection here.


# ---------------------------------------------------------------------------
# Synthetic rows and expected-error helper
# ---------------------------------------------------------------------------

ID_MAX_LENGTH = 20  # VARCHAR(20)

# Fixed UTC timestamps with microseconds to exercise DATETIME(6).
CREATED_UTC = datetime(2026, 12, 1, 9, 0, 0, 123456)
UPDATED_UTC = datetime(2026, 12, 2, 10, 30, 0, 654321)
MODIFIED_UTC = datetime(2026, 12, 2, 10, 30, 0, 654321)


def new_id(prefix: str) -> str:
    """Return a collision-resistant synthetic ID, e.g. ITD3F9A0C1B2D4E5F60.

    The IT prefix marks integration test rows, which never reuse the DOC, EMP
    or DEP prefixes of generated business data.
    """
    identifier = f"{prefix}{uuid.uuid4().hex[:16].upper()}"
    assert len(identifier) <= ID_MAX_LENGTH
    return identifier


def insert_document(
    cursor: MySQLCursorAbstract, document_id: str | None = None, **overrides: Any
) -> dict[str, Any]:
    """Insert one valid synthetic document, optionally overriding fields."""
    row = {
        "document_id": document_id or new_id("ITD"),
        "document_name": "Synthetic integration test document",
        "document_type": "POLICY",
        "department_id": "ITDEP",
        "owner_id": "ITEMP",
        "created_date": CREATED_UTC,
        "updated_date": UPDATED_UTC,
        "expiry_date": date(2027, 12, 31),
        "document_status": "ACTIVE",
        "current_version": 1,
        "file_format": "PDF",
        "file_size_kb": 128,
        **overrides,
    }
    cursor.execute(
        """
        INSERT INTO documents (
            document_id, document_name, document_type, department_id, owner_id,
            created_date, updated_date, expiry_date, document_status,
            current_version, file_format, file_size_kb
        ) VALUES (
            %(document_id)s, %(document_name)s, %(document_type)s,
            %(department_id)s, %(owner_id)s, %(created_date)s, %(updated_date)s,
            %(expiry_date)s, %(document_status)s, %(current_version)s,
            %(file_format)s, %(file_size_kb)s
        )
        """,
        row,
    )
    return row


def insert_version(
    cursor: MySQLCursorAbstract,
    document_id: str,
    version_number: int = 1,
    version_id: str | None = None,
    **overrides: Any,
) -> dict[str, Any]:
    """Insert one valid synthetic version, optionally overriding fields."""
    row = {
        "version_id": version_id or new_id("ITV"),
        "document_id": document_id,
        "version_number": version_number,
        "modified_by": "ITEMP",
        "modified_date": MODIFIED_UTC,
        "file_size_kb": 128,
        "change_description": "Synthetic integration test version",
        **overrides,
    }
    cursor.execute(
        """
        INSERT INTO document_versions (
            version_id, document_id, version_number, modified_by,
            modified_date, file_size_kb, change_description
        ) VALUES (
            %(version_id)s, %(document_id)s, %(version_number)s, %(modified_by)s,
            %(modified_date)s, %(file_size_kb)s, %(change_description)s
        )
        """,
        row,
    )
    return row


def select_document(cursor: MySQLCursorAbstract, document_id: str) -> dict[str, Any]:
    cursor.execute("SELECT * FROM documents WHERE document_id = %s", (document_id,))
    return cursor.fetchone()


def select_version(cursor: MySQLCursorAbstract, version_id: str) -> dict[str, Any]:
    cursor.execute(
        "SELECT * FROM document_versions WHERE version_id = %s", (version_id,)
    )
    return cursor.fetchone()


def count_test_rows(cursor: MySQLCursorAbstract, document_id: str) -> tuple[int, int]:
    """Count (documents, versions) rows for one synthetic document ID."""
    cursor.execute(
        "SELECT COUNT(*) AS row_count FROM documents WHERE document_id = %s",
        (document_id,),
    )
    documents = cursor.fetchone()["row_count"]
    cursor.execute(
        "SELECT COUNT(*) AS row_count FROM document_versions WHERE document_id = %s",
        (document_id,),
    )
    versions = cursor.fetchone()["row_count"]
    return documents, versions


@contextmanager
def raises_mysql_error(errno: int, expected_in_message: str) -> Iterator[None]:
    """Expect one specific MySQL error that names the violated key or constraint.

    Only mysql.connector errors are caught, and the test fails if the error
    number or the constraint name differs, so an unrelated database error is
    never mistaken for the expected rejection.
    """
    with pytest.raises(mysql.connector.Error) as caught:
        yield
    error = caught.value
    assert error.errno == errno, (
        f"Expected MySQL error {errno}, got {error.errno}: {error.msg}"
    )
    assert expected_in_message in (error.msg or ""), (
        f"Expected {expected_in_message!r} in MySQL error message: {error.msg}"
    )


# ---------------------------------------------------------------------------
# Schema tests (read-only)
# ---------------------------------------------------------------------------


def test_connected_to_expected_local_database(
    mysql_settings: MySQLSettings, schema_metadata: SchemaMetadata
) -> None:
    assert mysql_settings.host in LOCAL_HOSTS
    assert schema_metadata.database == EXPECTED_DATABASE


@pytest.mark.parametrize("table", TABLES)
def test_required_table_exists(schema_metadata: SchemaMetadata, table: str) -> None:
    assert not missing_table(schema_metadata, table), (
        f"{table} is missing: run the database/ DDL scripts in order"
    )


@pytest.mark.parametrize("table", TABLES)
def test_columns_and_types_match_contract(
    schema_metadata: SchemaMetadata, table: str
) -> None:
    differences = column_differences(schema_metadata, table)
    assert not differences, format_differences(differences)


@pytest.mark.parametrize("table", TABLES)
def test_column_nullability_matches_contract(
    schema_metadata: SchemaMetadata, table: str
) -> None:
    differences = nullability_differences(schema_metadata, table)
    assert not differences, format_differences(differences)


@pytest.mark.parametrize("table", TABLES)
def test_primary_key_matches_contract(
    schema_metadata: SchemaMetadata, table: str
) -> None:
    differences = index_differences(schema_metadata, table, PRIMARY_KEY)
    assert not differences, format_differences(differences)


def test_foreign_key_references_documents_with_restrict(
    schema_metadata: SchemaMetadata,
) -> None:
    differences = [
        difference
        for table in TABLES
        for difference in foreign_key_differences(schema_metadata, table)
    ]
    assert not differences, format_differences(differences)


def test_unique_version_pair_constraint_in_column_order(
    schema_metadata: SchemaMetadata,
) -> None:
    differences = index_differences(
        schema_metadata, "document_versions", UNIQUE_VERSION_PAIR
    )
    assert not differences, format_differences(differences)


@pytest.mark.parametrize("table", TABLES)
def test_check_constraints_defined_and_enforced(
    schema_metadata: SchemaMetadata, table: str
) -> None:
    differences = check_differences(schema_metadata, table)
    assert not differences, format_differences(differences)


@pytest.mark.parametrize("table", TABLES)
def test_extraction_index_in_column_order(
    schema_metadata: SchemaMetadata, table: str
) -> None:
    differences = index_differences(schema_metadata, table, EXTRACTION_INDEXES[table])
    assert not differences, format_differences(differences)


@pytest.mark.parametrize("table", TABLES)
def test_no_unexpected_or_redundant_indexes(
    schema_metadata: SchemaMetadata, table: str
) -> None:
    differences = unexpected_index_differences(schema_metadata, table)
    assert not differences, format_differences(differences)


@pytest.mark.parametrize("table", TABLES)
def test_table_uses_innodb_and_utf8mb4(
    schema_metadata: SchemaMetadata, table: str
) -> None:
    differences = table_setting_differences(schema_metadata, table)
    assert not differences, format_differences(differences)


# ---------------------------------------------------------------------------
# Constraint behaviour tests (transactional, always rolled back)
# ---------------------------------------------------------------------------


def test_valid_document_insert_succeeds(cursor: MySQLCursorAbstract) -> None:
    inserted = insert_document(cursor)
    stored = select_document(cursor, inserted["document_id"])
    # Equality includes microseconds, confirming DATETIME(6) precision.
    assert stored == inserted


def test_valid_document_version_insert_succeeds(cursor: MySQLCursorAbstract) -> None:
    document = insert_document(cursor)
    inserted = insert_version(cursor, document["document_id"])
    assert select_version(cursor, inserted["version_id"]) == inserted


def test_multiple_versions_of_one_document_accepted(
    cursor: MySQLCursorAbstract,
) -> None:
    document = insert_document(cursor, current_version=3)
    for number in (1, 2, 3):
        insert_version(cursor, document["document_id"], version_number=number)
    cursor.execute(
        "SELECT version_number FROM document_versions WHERE document_id = %s "
        "ORDER BY version_number",
        (document["document_id"],),
    )
    assert [row["version_number"] for row in cursor.fetchall()] == [1, 2, 3]


def test_same_version_number_allowed_across_documents(
    cursor: MySQLCursorAbstract,
) -> None:
    first = insert_document(cursor)
    second = insert_document(cursor)
    insert_version(cursor, first["document_id"], version_number=1)
    insert_version(cursor, second["document_id"], version_number=1)
    assert count_test_rows(cursor, first["document_id"]) == (1, 1)
    assert count_test_rows(cursor, second["document_id"]) == (1, 1)


def test_duplicate_document_id_rejected(cursor: MySQLCursorAbstract) -> None:
    document = insert_document(cursor)
    with raises_mysql_error(errorcode.ER_DUP_ENTRY, "documents.PRIMARY"):
        insert_document(cursor, document_id=document["document_id"])


def test_duplicate_version_id_rejected(cursor: MySQLCursorAbstract) -> None:
    document = insert_document(cursor, current_version=2)
    version = insert_version(cursor, document["document_id"], version_number=1)
    with raises_mysql_error(errorcode.ER_DUP_ENTRY, "document_versions.PRIMARY"):
        # Different version number, so only the primary key is violated.
        insert_version(
            cursor,
            document["document_id"],
            version_number=2,
            version_id=version["version_id"],
        )


def test_duplicate_document_version_pair_rejected(
    cursor: MySQLCursorAbstract,
) -> None:
    document = insert_document(cursor)
    insert_version(cursor, document["document_id"], version_number=1)
    with raises_mysql_error(errorcode.ER_DUP_ENTRY, UNIQUE_VERSION_PAIR):
        # A new version_id does not help: the (document_id, version_number)
        # pair already exists.
        insert_version(cursor, document["document_id"], version_number=1)


def test_version_for_missing_document_rejected(
    cursor: MySQLCursorAbstract, schema_metadata: SchemaMetadata
) -> None:
    """A version whose parent document does not exist is rejected.

    MySQL reports a missing parent with one of two error codes:

    * 1452 (ER_NO_REFERENCED_ROW_2): detailed message naming the constraint.
    * 1216 (ER_NO_REFERENCED_ROW): generic message without the constraint
      name. MySQL sends it, for example, when the user may not see the
      details of the parent table. It was observed on MySQL 8.0.46.

    For 1216 the message cannot prove which constraint fired. This test then
    relies on the missing-parent precondition checked here, and on the
    foreign key metadata verified independently from information_schema.
    """
    missing_document_id = new_id("ITX")  # never inserted

    # Preconditions: the parent really is absent, and the only foreign key on
    # document_versions is the expected one (so no other constraint can fire).
    assert count_test_rows(cursor, missing_document_id) == (0, 0)
    fk_differences = foreign_key_differences(schema_metadata, "document_versions")
    assert not fk_differences, format_differences(fk_differences)

    with pytest.raises(mysql.connector.IntegrityError) as caught:
        insert_version(cursor, missing_document_id)
    error = caught.value

    assert error.errno in FOREIGN_KEY_PARENT_MISSING_ERRNOS, (
        f"Expected MySQL error 1216 or 1452, got {error.errno}: {error.msg}"
    )
    assert error.sqlstate == INTEGRITY_SQLSTATE, (
        f"Expected SQLSTATE {INTEGRITY_SQLSTATE}, got {error.sqlstate}"
    )
    message = error.msg or ""
    assert FOREIGN_KEY_FAILURE_TEXT in message, (
        f"Expected {FOREIGN_KEY_FAILURE_TEXT!r} in MySQL error message: {message}"
    )
    if error.errno == errorcode.ER_NO_REFERENCED_ROW_2:
        # The detailed message names the violated constraint: check it.
        assert VERSION_FOREIGN_KEY in message, (
            f"Expected {VERSION_FOREIGN_KEY!r} in MySQL error message: {message}"
        )

    # The rejected row was not stored.
    assert count_test_rows(cursor, missing_document_id) == (0, 0)


@pytest.mark.parametrize("version_number", [0, -1])
def test_nonpositive_version_number_rejected(
    cursor: MySQLCursorAbstract, version_number: int
) -> None:
    document = insert_document(cursor)
    with raises_mysql_error(
        errorcode.ER_CHECK_CONSTRAINT_VIOLATED, CHECK_VERSION_NUMBER
    ):
        insert_version(cursor, document["document_id"], version_number=version_number)


@pytest.mark.parametrize("current_version", [0, -1])
def test_nonpositive_current_version_rejected(
    cursor: MySQLCursorAbstract, current_version: int
) -> None:
    with raises_mysql_error(
        errorcode.ER_CHECK_CONSTRAINT_VIOLATED, CHECK_CURRENT_VERSION
    ):
        insert_document(cursor, current_version=current_version)


@pytest.mark.parametrize("table", TABLES)
def test_negative_file_size_rejected(cursor: MySQLCursorAbstract, table: str) -> None:
    if table == "documents":
        with raises_mysql_error(
            errorcode.ER_CHECK_CONSTRAINT_VIOLATED, CHECK_DOCUMENT_SIZE
        ):
            insert_document(cursor, file_size_kb=-1)
    else:
        document = insert_document(cursor)
        with raises_mysql_error(
            errorcode.ER_CHECK_CONSTRAINT_VIOLATED, CHECK_VERSION_SIZE
        ):
            insert_version(cursor, document["document_id"], file_size_kb=-1)


@pytest.mark.parametrize("table", TABLES)
def test_zero_file_size_accepted(cursor: MySQLCursorAbstract, table: str) -> None:
    if table == "documents":
        document = insert_document(cursor, file_size_kb=0)
        stored = select_document(cursor, document["document_id"])
    else:
        document = insert_document(cursor)
        version = insert_version(cursor, document["document_id"], file_size_kb=0)
        stored = select_version(cursor, version["version_id"])
    assert stored["file_size_kb"] == 0


@pytest.mark.parametrize("column", ["owner_id", "expiry_date"])
def test_optional_document_column_accepts_null(
    cursor: MySQLCursorAbstract, column: str
) -> None:
    document = insert_document(cursor, **{column: None})
    assert select_document(cursor, document["document_id"])[column] is None


def test_null_change_description_accepted(cursor: MySQLCursorAbstract) -> None:
    document = insert_document(cursor)
    version = insert_version(cursor, document["document_id"], change_description=None)
    assert select_version(cursor, version["version_id"])["change_description"] is None


def test_inserted_test_rows_are_rolled_back(
    mysql_settings: MySQLSettings, verified_schema: None
) -> None:
    document_id = new_id("ITD")

    with open_connection(mysql_settings) as connection:
        connection.start_transaction()
        test_cursor = connection.cursor(dictionary=True)
        try:
            insert_document(test_cursor, document_id=document_id)
            insert_version(test_cursor, document_id)
            assert count_test_rows(test_cursor, document_id) == (1, 1)
            connection.rollback()
            assert count_test_rows(test_cursor, document_id) == (0, 0)
        finally:
            test_cursor.close()

    # A separate session confirms nothing was committed.
    with open_connection(mysql_settings) as connection:
        check_cursor = connection.cursor(dictionary=True)
        try:
            assert count_test_rows(check_cursor, document_id) == (0, 0)
        finally:
            check_cursor.close()
