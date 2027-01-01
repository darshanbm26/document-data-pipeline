"""Test doubles for extraction tests: fake MySQL, fake HTTP and an in-process API.

Nothing here opens a network connection or a database connection, and no
real configuration is read. MySQL is simulated by a fake connection whose
rows are built from a generated fixture in a pytest temporary folder, as if
that fixture had been loaded. The RMS API is the real FastAPI application,
reached through a Requests adapter that calls it in-process via TestClient.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path
from typing import Any

import requests
from fastapi.testclient import TestClient
from requests.adapters import BaseAdapter
from requests.structures import CaseInsensitiveDict

from api.main import create_app
from api.settings import RmsFixture
from config.settings import MySQLSettings
from ingestion.contracts import DATASETS
from ingestion.rms import RecordsClient

SYNTHETIC_PASSWORD = "synthetic-Pa55word-never-printed"
SYNTHETIC_TOKEN = "synthetic-api-token-never-printed"
SETTINGS = MySQLSettings(
    host="127.0.0.1",
    port=3306,
    database="document_management_db",
    user="synthetic_user",
    password=SYNTHETIC_PASSWORD,
)
SMALL_SETTINGS = MySQLSettings(
    host="127.0.0.1",
    port=3306,
    database="document_management_small_db",
    user="synthetic_user",
    password=SYNTHETIC_PASSWORD,
)
API_URL = "http://127.0.0.1:8000"
TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"
TIMESTAMP_COLUMNS = {"created_date", "updated_date", "modified_date"}
DATE_COLUMNS = {"expiry_date"}


def database_rows(path: Path, dataset: str) -> list[tuple[Any, ...]]:
    """Rows as MySQL Connector returns them: naive UTC datetimes and dates."""
    fields = DATASETS[dataset].fields
    rows = []
    with path.open(encoding="utf-8") as file:
        for line in file:
            record = json.loads(line)
            values = []
            for column in fields:
                value = record[column]
                if value is not None and column in TIMESTAMP_COLUMNS:
                    value = datetime.strptime(value, TIMESTAMP_FORMAT)
                elif value is not None and column in DATE_COLUMNS:
                    value = date.fromisoformat(value)
                values.append(value)
            rows.append(tuple(values))
    key = DATASETS[dataset].key
    rows.sort(key=lambda row: row[fields.index(key)])  # ORDER BY primary key
    return rows


def tables_from_fixture(variant_dir: Path) -> dict[str, list[tuple[Any, ...]]]:
    tables = {}
    for dataset, relative in (
        ("documents", "dms/documents.jsonl"),
        ("document_versions", "dms/document_versions.jsonl"),
    ):
        path = variant_dir / relative
        if path.is_file():
            tables[dataset] = database_rows(path, dataset)
    return tables


class FakeCursor:
    def __init__(self, connection: FakeConnection, buffered: bool) -> None:
        self.connection = connection
        self.buffered = buffered
        self._rows: list[tuple[Any, ...]] = []
        self.closed = False

    def execute(self, statement: str, params: Sequence[Any] | None = None) -> None:
        self.connection.statements.append(statement)
        if statement == "SELECT DATABASE()":
            self._rows = [(self.connection.reported_database,)]
            return
        table = statement.split(" FROM ")[1].split()[0]
        if table not in self.connection.tables:
            raise AssertionError(f"unexpected table {table}")
        self._rows = list(self.connection.tables[table])

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows.pop(0) if self._rows else None

    def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
        self.connection.fetch_sizes.append(size)
        chunk, self._rows = self._rows[:size], self._rows[size:]
        return chunk

    def close(self) -> None:
        self.closed = True


class FakeConnection:
    """Records every call so tests can check read-only, snapshot behaviour."""

    def __init__(self, tables: dict[str, list[tuple[Any, ...]]]) -> None:
        self.tables = tables
        # What SELECT DATABASE() returns: the database asked for when
        # connecting, unless a test simulates a misrouted connection.
        self.reported_database: Any = None
        self.statements: list[str] = []
        self.fetch_sizes: list[int] = []
        self.transaction: dict[str, Any] | None = None
        self.connect_kwargs: dict[str, Any] = {}
        self.rolled_back = False
        self.committed = False
        self.closed = False
        self.cursors: list[FakeCursor] = []

    def start_transaction(self, **kwargs: Any) -> None:
        self.transaction = kwargs

    def cursor(self, buffered: bool = True) -> FakeCursor:
        cursor = FakeCursor(self, buffered)
        self.cursors.append(cursor)
        return cursor

    def rollback(self) -> None:
        self.rolled_back = True

    def commit(self) -> None:  # pragma: no cover - extraction never commits
        self.committed = True

    def close(self) -> None:
        self.closed = True


class FakeConnector:
    """A stand-in for ``mysql.connector.connect``."""

    def __init__(
        self,
        tables: dict[str, list[tuple[Any, ...]]],
        reported_database: Any = "as-configured",
    ) -> None:
        self.connection = FakeConnection(tables)
        self.reported_database = reported_database
        self.calls = 0

    def __call__(self, **kwargs: Any) -> FakeConnection:
        self.calls += 1
        self.connection.connect_kwargs = kwargs
        self.connection.reported_database = (
            kwargs["database"]
            if self.reported_database == "as-configured"
            else self.reported_database
        )
        return self.connection


def never_connect(**kwargs: Any) -> Any:
    raise AssertionError("MySQL must not be contacted")


def make_response(
    status: int = 200,
    body: Any = None,
    headers: dict[str, str] | None = None,
    raw: bytes | None = None,
) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response._content = raw if raw is not None else json.dumps(body).encode("utf-8")
    response.headers = CaseInsensitiveDict(headers or {})
    response.encoding = "utf-8"
    return response


class ScriptedSession:
    """A fake Requests session returning scripted responses or exceptions.

    ``script`` maps a page number (or "health") to a list of outcomes used in
    order; the last outcome repeats. Each outcome is a Response or Exception.
    """

    def __init__(self, script: dict[Any, list[Any]]) -> None:
        self.script = {key: list(values) for key, values in script.items()}
        self.calls: list[dict[str, Any]] = []

    def get(self, url: str, **kwargs: Any) -> requests.Response:
        self.calls.append({"url": url, **kwargs})
        key = "health" if url.endswith("/health") else kwargs["params"]["page"]
        outcomes = self.script[key]
        outcome = outcomes.pop(0) if len(outcomes) > 1 else outcomes[0]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def healthy(profile: str = "small", variant: str = "clean") -> requests.Response:
    return make_response(200, {"status": "ok", "profile": profile, "variant": variant})


def page_body(
    items: list[dict[str, Any]],
    page: int,
    limit: int,
    total: int,
    next_page: int | None,
) -> dict[str, Any]:
    return {
        "items": items,
        "page": page,
        "limit": limit,
        "total": total,
        "next_page": next_page,
    }


def record(number: int) -> dict[str, Any]:
    return {
        "record_id": f"REC{number:06d}",
        "document_id": f"DOC{number:06d}",
        "retention_years": 7,
        "classification": "INTERNAL",
        "archive_status": "ACTIVE",
        "legal_hold": False,
        "retention_start_date": "2024-01-01",
        "retention_end_date": "2031-01-01",
        "last_updated": "2024-01-02T03:04:05.000006Z",
    }


def paged_script(
    records: list[dict[str, Any]], limit: int
) -> dict[Any, list[requests.Response]]:
    """A correct API: every page for ``records`` with ``limit`` per page."""
    script: dict[Any, list[requests.Response]] = {"health": [healthy()]}
    total = len(records)
    pages = max(1, -(-total // limit))
    for page in range(1, pages + 1):
        items = records[(page - 1) * limit : page * limit]
        next_page = page + 1 if page < pages else None
        script[page] = [
            make_response(200, page_body(items, page, limit, total, next_page))
        ]
    return script


def no_sleep(seconds: float) -> None:
    pass


class AppAdapter(BaseAdapter):
    """Send Requests calls to a FastAPI TestClient instead of the network."""

    def __init__(self, client: TestClient) -> None:
        super().__init__()
        self.client = client

    def send(
        self, request: requests.PreparedRequest, **kwargs: Any
    ) -> requests.Response:
        reply = self.client.request(
            request.method or "GET", request.url or "", headers=dict(request.headers)
        )
        response = make_response(reply.status_code, raw=reply.content)
        response.headers = CaseInsensitiveDict(reply.headers)
        response.url = request.url or ""
        response.request = request
        return response

    def close(self) -> None:
        pass


@contextmanager
def api_client(
    records_path: Path,
    profile: str | None = "small",
    variant: str | None = "clean",
) -> Iterator[RecordsClient]:
    """A RecordsClient talking in-process to the real API serving ``records_path``.

    ``profile`` and ``variant`` are what the API reports on /health.
    """
    app = create_app(RmsFixture("test", records_path, profile, variant))
    with TestClient(app) as test_client:
        session = requests.Session()
        session.mount("http://", AppAdapter(test_client))
        yield RecordsClient(API_URL, session, sleep=no_sleep)
