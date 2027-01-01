"""MySQL loader behaviour against an in-memory fake database.

The fake keeps committed rows apart from the open transaction, enforces the
primary keys and the documents -> document_versions foreign key, and records
every statement. No test connects to MySQL or reads .env.
"""

from __future__ import annotations

import re
import shutil
from pathlib import Path
from typing import Any

import pytest

from config.settings import ConfigurationError, MySQLSettings
from data_generator import mysql_loader
from data_generator.mysql_loader import LoadRefusedError, load_fixture

SETTINGS = MySQLSettings(
    host="127.0.0.1",
    port=3306,
    database="document_management_db",
    user="pipeline_user",
    password="SYNTHETIC-not-a-real-password",
)
SELECT_IN = re.compile(r"^SELECT (.+) FROM (\w+) WHERE (\w+) IN \(")
COUNT = re.compile(r"^SELECT COUNT\(\*\) FROM (\w+)$")
INSERT = re.compile(r"^INSERT INTO (\w+) ")


class FakeIntegrityError(Exception):
    pass


class FakeDatabase:
    def __init__(self, name: str = "document_management_db") -> None:
        self.name = name
        self.tables: dict[str, dict[str, tuple[Any, ...]]] = {
            "documents": {},
            "document_versions": {},
        }
        self.statements: list[str] = []
        self.fail_insert_into: str | None = None
        self.autocommit_override: bool | None = None
        self.connections: list[FakeConnection] = []
        self.commits = 0

    def connect(self, **kwargs: Any) -> FakeConnection:
        connection = FakeConnection(self, kwargs["autocommit"])
        if self.autocommit_override is not None:
            connection.autocommit = self.autocommit_override
        self.connections.append(connection)
        return connection


class FakeConnection:
    def __init__(self, database: FakeDatabase, autocommit: bool) -> None:
        self.database = database
        self.autocommit = autocommit
        self.pending: dict[str, dict[str, tuple[Any, ...]]] = {
            table: {} for table in database.tables
        }
        self.in_transaction = False
        self.rollbacks = 0
        self.closed = False

    def visible(self, table: str) -> dict[str, tuple[Any, ...]]:
        return {**self.database.tables[table], **self.pending[table]}

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def start_transaction(self) -> None:
        assert not self.in_transaction
        self.in_transaction = True

    def commit(self) -> None:
        for table, rows in self.pending.items():
            self.database.tables[table].update(rows)
        self.pending = {table: {} for table in self.pending}
        self.database.commits += 1
        self.in_transaction = False

    def rollback(self) -> None:
        self.pending = {table: {} for table in self.pending}
        self.rollbacks += 1
        self.in_transaction = False

    def close(self) -> None:
        self.closed = True


class FakeCursor:
    def __init__(self, connection: FakeConnection) -> None:
        self.connection = connection
        self.result: list[tuple[Any, ...]] = []

    def execute(self, sql: str, params: list[Any] | None = None) -> None:
        sql = " ".join(sql.split())
        self.connection.database.statements.append(sql)
        if sql == "SELECT DATABASE()":
            self.result = [(self.connection.database.name,)]
        elif match := COUNT.match(sql):
            self.result = [(len(self.connection.visible(match[1])),)]
        elif match := SELECT_IN.match(sql):
            rows = self.connection.visible(match[2])
            self.result = [rows[key] for key in params or [] if key in rows]
        else:
            raise AssertionError(f"Unexpected SQL: {sql}")

    def executemany(self, sql: str, rows: list[tuple[Any, ...]]) -> None:
        sql = " ".join(sql.split())
        self.connection.database.statements.append(sql)
        table = INSERT.match(sql)[1]
        if self.connection.database.fail_insert_into == table:
            raise RuntimeError("simulated failure during insert")
        for row in rows:
            if row[0] in self.connection.visible(table):
                raise FakeIntegrityError(f"duplicate key {row[0]}")
            if table == "document_versions" and row[1] not in self.connection.visible(
                "documents"
            ):
                raise FakeIntegrityError(f"foreign key: {row[1]}")
            self.connection.pending[table][row[0]] = row

    def fetchone(self) -> tuple[Any, ...]:
        return self.result[0]

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self.result)

    def close(self) -> None:
        pass


def never_connect(**kwargs: Any) -> None:
    raise AssertionError("must not connect")


def load(database: FakeDatabase, folder: Path, profile: str, **kwargs: Any):
    return load_fixture(
        folder,
        profile,
        kwargs.pop("variant", "clean"),
        SETTINGS,
        database.connect,
        **kwargs,
    )


def counts(database: FakeDatabase) -> dict[str, int]:
    return {table: len(rows) for table, rows in database.tables.items()}


def test_first_load_inserts_documents_before_versions(small_dir: Path) -> None:
    database = FakeDatabase()
    report = load(database, small_dir, "small")
    assert report.committed
    assert [
        (t.table, t.inserted, t.unchanged, t.conflicting) for t in report.tables
    ] == [
        ("documents", 1_000, 0, 0),
        ("document_versions", 2_500, 0, 0),
    ]
    assert counts(database) == {"documents": 1_000, "document_versions": 2_500}
    inserts = [s for s in database.statements if s.startswith("INSERT")]
    assert inserts[0].startswith("INSERT INTO documents ")
    assert inserts[-1].startswith("INSERT INTO document_versions ")
    assert database.connections[0].closed


def test_reloading_an_identical_fixture_changes_nothing(small_dir: Path) -> None:
    database = FakeDatabase()
    load(database, small_dir, "small")
    before = {table: dict(rows) for table, rows in database.tables.items()}
    report = load(database, small_dir, "small", batch_size=7)
    assert [(t.inserted, t.unchanged, t.existing_other) for t in report.tables] == [
        (0, 1_000, 0),
        (0, 2_500, 0),
    ]
    assert database.tables == before


def test_conflicting_existing_row_is_refused_and_rolled_back(demo_dir: Path) -> None:
    database = FakeDatabase()
    load(database, demo_dir, "demo")
    original = database.tables["documents"]["DOC002"]
    changed = (original[0], "Edited by hand", *original[2:])
    database.tables["documents"]["DOC002"] = changed
    with pytest.raises(LoadRefusedError, match="1 conflicting") as caught:
        load(database, demo_dir, "demo")
    assert "DOC002 differs in document_name" in str(caught.value)
    assert database.tables["documents"]["DOC002"] == changed  # never overwritten


def test_clean_then_faulty_variant_is_refused(small_dir: Path) -> None:
    database = FakeDatabase()
    load(database, small_dir, "small")
    before = {table: dict(rows) for table, rows in database.tables.items()}
    with pytest.raises(LoadRefusedError) as caught:
        load(database, small_dir, "small", variant="faulty")
    assert "differs in owner_id" in str(caught.value)
    assert database.tables == before


def test_rows_of_another_profile_are_refused(demo_dir: Path, small_dir: Path) -> None:
    database = FakeDatabase()
    load(database, demo_dir, "demo")
    with pytest.raises(LoadRefusedError, match="4 unrelated"):
        load(database, small_dir, "small")
    assert counts(database) == {"documents": 4, "document_versions": 0}


def test_failure_during_load_rolls_back_everything(small_dir: Path) -> None:
    database = FakeDatabase()
    database.fail_insert_into = "document_versions"
    with pytest.raises(RuntimeError, match="simulated failure"):
        load(database, small_dir, "small")
    assert counts(database) == {"documents": 0, "document_versions": 0}
    connection = database.connections[0]
    assert connection.rollbacks >= 1 and connection.closed
    assert database.commits == 0


def test_dry_run_commits_nothing(small_dir: Path) -> None:
    database = FakeDatabase()
    report = load(database, small_dir, "small", dry_run=True)
    assert not report.committed
    assert report.tables[0].inserted == 1_000
    assert counts(database) == {"documents": 0, "document_versions": 0}
    assert database.commits == 0


def test_demo_loads_documents_only(demo_dir: Path) -> None:
    database = FakeDatabase()
    report = load(database, demo_dir, "demo")
    assert [t.table for t in report.tables] == ["documents"]
    assert database.tables["documents"]["DOC003"][4] is None  # owner_id stays NULL


def test_sql_is_parameterized_and_never_destructive(small_dir: Path) -> None:
    database = FakeDatabase()
    load(database, small_dir, "small")
    forbidden = ("UPDATE", "DELETE", "DROP", "TRUNCATE", "ALTER", "CREATE", "REPLACE")
    for statement in database.statements:
        assert not statement.upper().startswith(forbidden)
        assert "DOC0" not in statement and "VER0" not in statement  # values are params


@pytest.mark.parametrize("host", ["db.example.test", "10.0.0.5"])
def test_non_local_host_is_refused_before_connecting(demo_dir: Path, host: str) -> None:
    settings = MySQLSettings(host, 3306, "document_management_db", "u", "p")
    with pytest.raises(LoadRefusedError, match="loopback"):
        load_fixture(demo_dir, "demo", "clean", settings, never_connect)


def test_unexpected_database_name_in_settings_is_refused(demo_dir: Path) -> None:
    settings = MySQLSettings("127.0.0.1", 3306, "other_db", "u", "p")
    with pytest.raises(LoadRefusedError, match="MYSQL_DATABASE"):
        load_fixture(demo_dir, "demo", "clean", settings, never_connect)


def test_connection_to_unexpected_database_is_refused(demo_dir: Path) -> None:
    database = FakeDatabase(name="other_db")
    with pytest.raises(LoadRefusedError, match="unexpected database"):
        load(database, demo_dir, "demo")
    assert database.commits == 0 and database.connections[0].closed


def test_autocommit_connection_is_refused(demo_dir: Path) -> None:
    database = FakeDatabase()
    database.autocommit_override = True
    with pytest.raises(LoadRefusedError, match="autocommit"):
        load(database, demo_dir, "demo")
    assert counts(database) == {"documents": 0, "document_versions": 0}


def test_edited_fixture_fails_checksum_before_connecting(
    demo_dir: Path, tmp_path: Path
) -> None:
    copy = tmp_path / "demo"
    shutil.copytree(demo_dir, copy)
    documents = copy / "clean" / "dms" / "documents.jsonl"
    documents.write_text(
        documents.read_text("utf-8").replace("EMP002", "EMP003"), "utf-8"
    )
    with pytest.raises(LoadRefusedError, match="checksum"):
        load_fixture(copy, "demo", "clean", SETTINGS, never_connect)


def test_profile_mismatch_is_refused(demo_dir: Path) -> None:
    with pytest.raises(LoadRefusedError, match="holds profile 'demo'"):
        load_fixture(demo_dir, "small", "clean", SETTINGS, never_connect)


def test_test_extracts_can_never_be_loaded(small_dir: Path) -> None:
    with pytest.raises(LoadRefusedError, match="variant"):
        load_fixture(small_dir, "small", "test_extracts", SETTINGS, never_connect)


def test_main_reports_missing_configuration_without_connecting(
    monkeypatch: pytest.MonkeyPatch,
    demo_dir: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import mysql.connector

    def missing_settings() -> MySQLSettings:
        raise ConfigurationError("Missing required configuration value: MYSQL_PASSWORD")

    monkeypatch.setattr(mysql_loader, "get_mysql_settings", missing_settings)
    monkeypatch.setattr(mysql.connector, "connect", never_connect)
    exit_code = mysql_loader.main(
        ["--profile", "demo", "--input-dir", str(demo_dir.parent)]
    )
    assert exit_code == 1
    assert "MYSQL_PASSWORD" in capsys.readouterr().err


# --- Allowlisted databases ---------------------------------------------------

SMALL_DB = "document_management_small_db"
SMALL_SETTINGS = MySQLSettings(
    "127.0.0.1", 3306, SMALL_DB, "pipeline_user", "SYNTHETIC-not-a-real-password"
)


def load_small_db(database: FakeDatabase, folder: Path, profile: str, **kwargs: Any):
    return load_fixture(
        folder,
        profile,
        kwargs.pop("variant", "clean"),
        SMALL_SETTINGS,
        database.connect,
        **kwargs,
    )


def test_allowlist_is_exactly_the_two_local_databases() -> None:
    assert mysql_loader.ALLOWED_DATABASES == {
        "document_management_db": {"demo", "small", "scale"},
        "document_management_small_db": {"small"},
    }


@pytest.mark.parametrize("profile", ["demo", "small"])
def test_default_database_still_accepts_its_profiles(
    demo_dir: Path, small_dir: Path, profile: str
) -> None:
    database = FakeDatabase("document_management_db")
    folder = demo_dir if profile == "demo" else small_dir
    assert load(database, folder, profile).committed


@pytest.mark.parametrize("variant", ["clean", "faulty"])
def test_small_database_loads_the_small_profile(small_dir: Path, variant: str) -> None:
    database = FakeDatabase(SMALL_DB)
    report = load_small_db(database, small_dir, "small", variant=variant)
    assert report.committed
    assert counts(database)["documents"] == 1_000
    expected_versions = 2_500 if variant == "clean" else 2_499
    assert counts(database)["document_versions"] == expected_versions
    assert database.connections[0].closed


def test_small_database_reload_is_idempotent(small_dir: Path) -> None:
    database = FakeDatabase(SMALL_DB)
    load_small_db(database, small_dir, "small")
    report = load_small_db(database, small_dir, "small")
    assert [t.inserted for t in report.tables] == [0, 0]
    assert [t.unchanged for t in report.tables] == [1_000, 2_500]


def test_small_database_keeps_mixed_variant_protection(small_dir: Path) -> None:
    database = FakeDatabase(SMALL_DB)
    load_small_db(database, small_dir, "small")
    before = {table: dict(rows) for table, rows in database.tables.items()}
    with pytest.raises(LoadRefusedError, match="conflict"):
        load_small_db(database, small_dir, "small", variant="faulty")
    assert database.tables == before


@pytest.mark.parametrize("profile", ["demo", "scale"])
def test_small_database_refuses_other_profiles_before_connecting(
    demo_dir: Path, profile: str
) -> None:
    with pytest.raises(LoadRefusedError, match="accepts only the small profile"):
        load_fixture(demo_dir, profile, "clean", SMALL_SETTINGS, never_connect)


@pytest.mark.parametrize(
    "name",
    [
        "other_db",
        "document_management_scale_db",
        "document_management_small_db_copy",
        "DOCUMENT_MANAGEMENT_SMALL_DB",
        " document_management_small_db",
        "document_management_db; DROP TABLE documents",
        "mysql",
    ],
)
def test_unknown_databases_are_refused_before_connecting(
    small_dir: Path, name: str
) -> None:
    settings = MySQLSettings("127.0.0.1", 3306, name, "u", "p")
    with pytest.raises(LoadRefusedError, match="MYSQL_DATABASE must be"):
        load_fixture(small_dir, "small", "clean", settings, never_connect)


@pytest.mark.parametrize("host", ["db.example.test", "10.0.0.5", "0.0.0.0"])
def test_small_database_on_a_non_local_host_is_refused(
    small_dir: Path, host: str
) -> None:
    settings = MySQLSettings(host, 3306, SMALL_DB, "u", "p")
    with pytest.raises(LoadRefusedError, match="loopback"):
        load_fixture(small_dir, "small", "clean", settings, never_connect)


@pytest.mark.parametrize(
    ("configured", "connected"),
    [
        (SMALL_DB, "document_management_db"),
        ("document_management_db", SMALL_DB),
        (SMALL_DB, None),
    ],
)
def test_connected_database_must_match_the_configured_one(
    small_dir: Path, configured: str, connected: str | None
) -> None:
    database = FakeDatabase(name=connected)  # type: ignore[arg-type]
    settings = MySQLSettings("127.0.0.1", 3306, configured, "u", "p")
    with pytest.raises(LoadRefusedError, match="unexpected database"):
        load_fixture(small_dir, "small", "clean", settings, database.connect)
    assert database.commits == 0 and database.connections[0].closed
    assert counts(database) == {"documents": 0, "document_versions": 0}


def test_main_selects_the_small_database_through_mysql_database(
    monkeypatch: pytest.MonkeyPatch,
    small_dir: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import mysql.connector

    from config.settings import get_mysql_settings

    # Synthetic environment mapping: the real environment and .env are not read.
    environ = {"MYSQL_DATABASE": SMALL_DB, "MYSQL_PASSWORD": "SYNTHETIC-password"}
    database = FakeDatabase(SMALL_DB)
    monkeypatch.setattr(
        mysql_loader, "get_mysql_settings", lambda: get_mysql_settings(environ)
    )
    monkeypatch.setattr(mysql.connector, "connect", database.connect)
    exit_code = mysql_loader.main(
        ["--profile", "small", "--input-dir", str(small_dir.parent)]
    )
    out = capsys.readouterr()
    assert exit_code == 0, out.err
    assert "committed" in out.out
    assert counts(database) == {"documents": 1_000, "document_versions": 2_500}
    assert "SYNTHETIC-password" not in out.out + out.err


def test_main_refuses_demo_into_the_small_database(
    monkeypatch: pytest.MonkeyPatch,
    demo_dir: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import mysql.connector

    from config.settings import get_mysql_settings

    environ = {"MYSQL_DATABASE": SMALL_DB, "MYSQL_PASSWORD": "SYNTHETIC-password"}
    monkeypatch.setattr(
        mysql_loader, "get_mysql_settings", lambda: get_mysql_settings(environ)
    )
    monkeypatch.setattr(mysql.connector, "connect", never_connect)
    exit_code = mysql_loader.main(
        ["--profile", "demo", "--input-dir", str(demo_dir.parent)]
    )
    assert exit_code == 1
    assert "accepts only the small profile" in capsys.readouterr().err
