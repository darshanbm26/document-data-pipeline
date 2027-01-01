"""Mock RMS API: pagination, filters, invalid input, lookups and fixture handling.

All fixtures are written to pytest temporary folders, so the tests need no
generated datasets, credentials, MySQL or running server. TestClient is used
as a context manager so that the application's startup (fixture load) runs.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from api import repository
from api.main import create_app
from api.settings import RmsFixture

BASE = "2026-01-01T"
AFTER_ALL = "2026-01-02T00:00:00Z"  # later than every synthetic record
RECORD_COUNT = 25


def make_record(number: int, last_updated: str, **overrides: Any) -> dict[str, Any]:
    return {
        "record_id": f"REC{number:06d}",
        "document_id": f"DOC{number:06d}",
        "retention_years": 7,
        "classification": "INTERNAL",
        "archive_status": "ACTIVE",
        "legal_hold": False,
        "retention_start_date": "2025-01-01",
        "retention_end_date": "2032-01-01",
        "last_updated": last_updated,
        **overrides,
    }


def timestamp(hour: int) -> str:
    return f"{BASE}{hour:02d}:00:00.000000Z"


def synthetic_records() -> list[dict[str, Any]]:
    """25 records; pairs share a timestamp so record_id must break ties.

    File order is reversed, so the API has to sort. A few records carry source
    values that must be served unchanged.
    """
    records = [make_record(n, timestamp(n // 2)) for n in range(1, RECORD_COUNT + 1)]
    records[2]["legal_hold"] = True
    records[3]["classification"] = None
    records[4]["retention_end_date"] = "2027-02-30"  # impossible date, kept
    records[5]["last_updated"] = f"{BASE}02:00:00.000000+00:00"  # same instant as Z
    return list(reversed(records))


def write_fixture(path: Path, rows: list[Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows),
        encoding="utf-8",
    )
    return path


def expected_order(records: list[dict[str, Any]]) -> list[str]:
    """Sort independently of the API: by parsed timestamp, then record_id."""
    return [
        r["record_id"]
        for r in sorted(
            records,
            key=lambda r: (datetime.fromisoformat(r["last_updated"]), r["record_id"]),
        )
    ]


@contextmanager
def api_client(path: Path) -> Iterator[TestClient]:
    with TestClient(create_app(RmsFixture("test", path))) as client:
        yield client


@pytest.fixture(scope="module")
def records() -> list[dict[str, Any]]:
    return synthetic_records()


@pytest.fixture(scope="module")
def client(
    tmp_path_factory: pytest.TempPathFactory, records: list[dict[str, Any]]
) -> Iterator[TestClient]:
    path = write_fixture(tmp_path_factory.mktemp("rms") / "records.jsonl", records)
    with api_client(path) as test_client:
        yield test_client


def ids(response_json: dict[str, Any]) -> list[str]:
    return [item["record_id"] for item in response_json["items"]]


# --- Health -------------------------------------------------------------------


def test_health_is_ok_when_fixture_loaded(client: TestClient) -> None:
    response = client.get("/health")
    assert response.status_code == 200
    # This test fixture has no profile or variant, so both are reported as null.
    assert response.json() == {"status": "ok", "profile": None, "variant": None}


@pytest.mark.parametrize(
    ("profile", "variant"), [("small", "clean"), ("scale", "faulty")]
)
def test_health_reports_the_fixture_identity(
    tmp_path: Path, records: list[dict[str, Any]], profile: str, variant: str
) -> None:
    path = write_fixture(tmp_path / "records.jsonl", records)
    fixture = RmsFixture(f"{profile}/{variant}", path, profile, variant)
    with TestClient(create_app(fixture)) as client:
        response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "profile": profile, "variant": variant}


def test_unavailable_health_still_reports_identity_without_paths(
    tmp_path: Path,
) -> None:
    fixture = RmsFixture("small/faulty", tmp_path / "absent.jsonl", "small", "faulty")
    with TestClient(create_app(fixture)) as client:
        response = client.get("/health")
    assert response.status_code == 503
    assert response.json() == {
        "status": "unavailable",
        "detail": "The RMS records fixture is not available",
        "profile": "small",
        "variant": "faulty",
    }
    assert str(tmp_path) not in response.text


def test_openapi_documents_the_health_identity(client: TestClient) -> None:
    schema = client.get("/openapi.json").json()["components"]["schemas"]
    assert set(schema["HealthResponse"]["properties"]) == {
        "status",
        "profile",
        "variant",
    }


def test_missing_fixture_reports_unavailable_without_leaking_paths(
    tmp_path: Path,
) -> None:
    with api_client(tmp_path / "absent" / "records.jsonl") as client:
        health = client.get("/health")
        assert health.status_code == 503
        assert health.json()["status"] == "unavailable"
        for url in ("/api/records", "/api/records/DOC000001"):
            assert client.get(url).status_code == 503
        assert str(tmp_path) not in health.text


@pytest.mark.parametrize(
    "content",
    [
        pytest.param(b'{"record_id": "REC000001",\n', id="invalid-json"),
        pytest.param(b"[1, 2, 3]\n", id="array-not-object"),
        pytest.param(b'"just a string"\n', id="string-not-object"),
        pytest.param(b"\xff\xfe not utf-8\n", id="invalid-utf8"),
    ],
)
def test_malformed_fixture_is_unavailable(tmp_path: Path, content: bytes) -> None:
    path = tmp_path / "records.jsonl"
    path.write_bytes(content)
    with api_client(path) as client:
        assert client.get("/health").status_code == 503


@pytest.mark.parametrize(
    "change",
    [
        pytest.param({"record_id": None}, id="missing-record-id"),
        pytest.param({"record_id": 1}, id="numeric-record-id"),
        pytest.param({"record_id": ""}, id="empty-record-id"),
        pytest.param({"document_id": None}, id="null-document-id"),
        pytest.param({"last_updated": "not a time"}, id="bad-last-updated"),
        pytest.param({"last_updated": "2026-01-01T00:00:00"}, id="naive-last-updated"),
        pytest.param({"last_updated": "2026-01-01T05:30:00+05:30"}, id="non-utc"),
        pytest.param({"unexpected": "x"}, id="unexpected-field"),
        pytest.param({"legal_hold": 1.5}, id="float-legal-hold"),
    ],
)
def test_structurally_invalid_record_makes_fixture_unavailable(
    tmp_path: Path, change: dict[str, Any]
) -> None:
    record = make_record(1, timestamp(1))
    record.update(change)
    if change == {"record_id": None}:
        del record["record_id"]
    path = write_fixture(
        tmp_path / "records.jsonl", [make_record(2, timestamp(2)), record]
    )
    with api_client(path) as client:
        assert client.get("/health").status_code == 503


def test_duplicate_record_id_makes_fixture_unavailable(tmp_path: Path) -> None:
    record = make_record(1, timestamp(1))
    path = write_fixture(tmp_path / "records.jsonl", [record, record])
    with api_client(path) as client:
        assert client.get("/health").status_code == 503


def test_blank_lines_are_ignored(tmp_path: Path) -> None:
    path = tmp_path / "records.jsonl"
    line = json.dumps(make_record(1, timestamp(1)))
    path.write_text(f"{line}\n\n", encoding="utf-8")
    with api_client(path) as client:
        assert client.get("/api/records").json()["total"] == 1


# --- Pagination ---------------------------------------------------------------


def test_default_pagination(client: TestClient, records: list[dict[str, Any]]) -> None:
    body = client.get("/api/records").json()
    assert (body["page"], body["limit"], body["total"], body["next_page"]) == (
        1,
        100,
        RECORD_COUNT,
        None,
    )
    assert ids(body) == expected_order(records)


@pytest.mark.parametrize(
    ("page", "limit", "count", "next_page"),
    [
        pytest.param(1, 10, 10, 2, id="first-page"),
        pytest.param(2, 10, 10, 3, id="middle-page"),
        pytest.param(3, 10, 5, None, id="final-partial-page"),
        pytest.param(5, 5, 5, None, id="final-complete-page"),
        pytest.param(4, 10, 0, None, id="beyond-last-page"),
        pytest.param(1000, 10, 0, None, id="far-beyond-last-page"),
        pytest.param(1, 1, 1, 2, id="limit-1"),
        pytest.param(25, 1, 1, None, id="limit-1-last"),
        pytest.param(1, 1000, 25, None, id="limit-1000"),
    ],
)
def test_explicit_pages(
    client: TestClient,
    records: list[dict[str, Any]],
    page: int,
    limit: int,
    count: int,
    next_page: int | None,
) -> None:
    body = client.get("/api/records", params={"page": page, "limit": limit}).json()
    start = (page - 1) * limit
    assert ids(body) == expected_order(records)[start : start + limit]
    assert len(body["items"]) == count
    assert (body["page"], body["limit"], body["total"]) == (page, limit, RECORD_COUNT)
    assert body["next_page"] == next_page


@pytest.mark.parametrize("limit", [1, 3, 7, 10, 25, 1000])
def test_following_next_page_returns_every_record_once(
    client: TestClient, records: list[dict[str, Any]], limit: int
) -> None:
    collected: list[str] = []
    page: int | None = 1
    while page is not None:
        body = client.get("/api/records", params={"page": page, "limit": limit}).json()
        collected.extend(ids(body))
        page = body["next_page"]
    assert collected == expected_order(records)  # no gaps, no duplicates


def test_equal_timestamps_are_ordered_by_record_id(client: TestClient) -> None:
    body = client.get("/api/records", params={"limit": 1000}).json()
    items = body["items"]
    keys = [(datetime.fromisoformat(i["last_updated"]), i["record_id"]) for i in items]
    assert keys == sorted(keys)
    stamps = [k[0] for k in keys]
    assert len(set(stamps)) < len(stamps)  # the fixture really has equal timestamps


def test_repeated_requests_are_byte_identical(client: TestClient) -> None:
    params = {"page": 2, "limit": 7}
    first = client.get("/api/records", params=params)
    second = client.get("/api/records", params=params)
    assert first.content == second.content
    assert first.headers["content-type"] == "application/json"


@pytest.mark.parametrize(
    "params",
    [
        {"page": 0},
        {"page": -1},
        {"limit": 0},
        {"limit": -5},
        {"limit": 1001},
        {"page": "abc"},
        {"page": "1.5"},
        {"limit": "ten"},
        {"page": ""},
        {"pages": 2},  # unknown parameter
    ],
)
def test_invalid_pagination_parameters_are_rejected(
    client: TestClient, params: dict[str, Any]
) -> None:
    response = client.get("/api/records", params=params)
    assert response.status_code == 422
    for error in response.json()["detail"]:
        assert set(error) <= {"loc", "msg", "type"}  # no echoed input


# --- Timestamp filters ----------------------------------------------------------


def expected_window(
    records: list[dict[str, Any]], start: str | None, end: str | None
) -> list[str]:
    low = datetime.fromisoformat(start) if start else None
    high = datetime.fromisoformat(end) if end else None
    selected = [
        r
        for r in records
        if (low is None or datetime.fromisoformat(r["last_updated"]) >= low)
        and (high is None or datetime.fromisoformat(r["last_updated"]) < high)
    ]
    return expected_order(selected)


@pytest.mark.parametrize(
    ("start", "end"),
    [
        pytest.param(timestamp(5), None, id="inclusive-from"),
        pytest.param(None, timestamp(5), id="exclusive-before"),
        pytest.param(timestamp(3), timestamp(8), id="combined"),
        pytest.param("2026-01-01T03:00:00+00:00", None, id="plus-zero-offset"),
        pytest.param("2026-01-01T02:00:00Z", "2026-01-01T03:00:00Z", id="one-hour"),
        pytest.param(AFTER_ALL, None, id="empty-after-all"),
        pytest.param(None, "2025-12-31T00:00:00Z", id="empty-before-all"),
    ],
)
def test_timestamp_filters(
    client: TestClient,
    records: list[dict[str, Any]],
    start: str | None,
    end: str | None,
) -> None:
    params = {"limit": 1000}
    if start:
        params["updated_from"] = start
    if end:
        params["updated_before"] = end
    body = client.get("/api/records", params=params).json()
    expected = expected_window(records, start, end)
    assert ids(body) == expected
    assert body["total"] == len(expected)
    assert body["next_page"] is None


def test_boundary_records_are_included_from_and_excluded_before(
    client: TestClient,
) -> None:
    # Records 10 and 11 were updated at exactly 05:00.
    at_five = {"REC000010", "REC000011"}
    included = ids(
        client.get("/api/records", params={"updated_from": timestamp(5)}).json()
    )
    excluded = ids(
        client.get("/api/records", params={"updated_before": timestamp(5)}).json()
    )
    assert at_five <= set(included)
    assert at_five.isdisjoint(excluded)


def test_filtered_pagination_totals_and_next_page(
    client: TestClient, records: list[dict[str, Any]]
) -> None:
    start, end = timestamp(3), timestamp(8)
    expected = expected_window(records, start, end)
    assert len(expected) == 9  # 4 + 4 + 1 over three pages of 4
    params = {"updated_from": start, "updated_before": end, "limit": 4}
    pages = [
        client.get("/api/records", params={**params, "page": page}).json()
        for page in (1, 2, 3, 4)
    ]
    assert [p["total"] for p in pages] == [9, 9, 9, 9]
    assert [p["next_page"] for p in pages] == [2, 3, None, None]
    assert [len(p["items"]) for p in pages] == [4, 4, 1, 0]
    assert [i for p in pages for i in ids(p)] == expected


def test_empty_filtered_result_beyond_first_page(client: TestClient) -> None:
    body = client.get(
        "/api/records", params={"updated_from": AFTER_ALL, "page": 3}
    ).json()
    assert body == {"items": [], "page": 3, "limit": 100, "total": 0, "next_page": None}


@pytest.mark.parametrize(
    "params",
    [
        pytest.param({"updated_from": "yesterday"}, id="words"),
        pytest.param({"updated_from": "2026-13-01T00:00:00Z"}, id="bad-month"),
        pytest.param({"updated_from": "2026-01-01"}, id="date-only"),
        pytest.param({"updated_from": "1767225600"}, id="unix-seconds"),
        pytest.param({"updated_from": ""}, id="empty"),
        pytest.param({"updated_before": "2026-01-01T00:00:00"}, id="naive"),
        pytest.param({"updated_from": "2026-01-01T05:30:00+05:30"}, id="non-utc"),
        pytest.param(
            {"updated_from": timestamp(5), "updated_before": timestamp(5)},
            id="equal-range",
        ),
        pytest.param(
            {"updated_from": timestamp(6), "updated_before": timestamp(5)},
            id="reversed-range",
        ),
    ],
)
def test_invalid_timestamps_are_rejected(
    client: TestClient, params: dict[str, str]
) -> None:
    assert client.get("/api/records", params=params).status_code == 422


# --- Document lookup and source values --------------------------------------------


def test_lookup_by_document_id_returns_the_source_record(
    client: TestClient, records: list[dict[str, Any]]
) -> None:
    source = {r["document_id"]: r for r in records}
    response = client.get("/api/records/DOC000003")
    assert response.status_code == 200
    assert response.json() == source["DOC000003"]
    assert response.json()["legal_hold"] is True


def test_lookup_uses_document_id_not_record_id(client: TestClient) -> None:
    assert client.get("/api/records/REC000003").status_code == 404


@pytest.mark.parametrize("document_id", ["DOC999999", "doc000001", "X"])
def test_unknown_document_returns_404(client: TestClient, document_id: str) -> None:
    response = client.get(f"/api/records/{document_id}")
    assert response.status_code == 404
    assert response.json() == {"detail": "No record for this document"}


def test_overlong_document_id_is_rejected(client: TestClient) -> None:
    assert client.get(f"/api/records/{'D' * 21}").status_code == 422


def test_duplicate_document_registration_returns_409(tmp_path: Path) -> None:
    rows = [
        make_record(1, timestamp(1)),
        make_record(2, timestamp(2), document_id="DOC000001"),
    ]
    with api_client(write_fixture(tmp_path / "records.jsonl", rows)) as client:
        assert client.get("/api/records/DOC000001").status_code == 409
        # The list still serves both rows, so the fault stays visible downstream.
        assert client.get("/api/records").json()["total"] == 2


def test_source_values_are_served_unchanged(
    client: TestClient, records: list[dict[str, Any]]
) -> None:
    served = {
        item["record_id"]: item
        for item in client.get("/api/records", params={"limit": 1000}).json()["items"]
    }
    assert served == {r["record_id"]: r for r in records}
    assert served["REC000004"]["classification"] is None
    assert served["REC000005"]["retention_end_date"] == "2027-02-30"
    assert served["REC000006"]["last_updated"].endswith("+00:00")
    assert isinstance(served["REC000001"]["legal_hold"], bool)
    assert isinstance(served["REC000001"]["retention_years"], int)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("legal_hold", "yes"),
        ("legal_hold", 1),
        ("retention_years", "7"),
        ("retention_start_date", "31/12/2025"),
        ("archive_status", None),
    ],
)
def test_business_quality_faults_are_not_cleaned(
    tmp_path: Path, field: str, value: Any
) -> None:
    rows = [make_record(1, timestamp(1), **{field: value})]
    with api_client(write_fixture(tmp_path / "records.jsonl", rows)) as client:
        served = client.get("/api/records/DOC000001").json()
    assert served[field] == value
    assert type(served[field]) is type(value)


def test_generated_faulty_fixture_serves_its_faults(small_dir: Path) -> None:
    """Uses the generator's small profile, created in a temporary folder."""
    path = small_dir / "faulty" / "rms" / "records.jsonl"
    expected = json.loads(
        (small_dir / "expected" / "expected_errors.json").read_text("utf-8")
    )
    faults = {f["expected_rule"]: f for f in expected["faults"]}
    with api_client(path) as client:
        invalid = faults["INVALID_DATE"]
        record = client.get(f"/api/records/{invalid['document_id']}").json()
        assert record["retention_end_date"] == invalid["injected_value"]
        missing = faults["MISSING_RMS"]["document_id"]
        assert client.get(f"/api/records/{missing}").status_code == 404
        orphan = faults["MISSING_DMS"]["document_id"]
        assert client.get(f"/api/records/{orphan}").status_code == 200
        assert client.get("/api/records").json()["total"] == 1000


# --- Snapshot and lifecycle -----------------------------------------------------


def test_snapshot_is_loaded_once_and_never_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = write_fixture(tmp_path / "records.jsonl", synthetic_records())
    calls = []
    original = repository.load_snapshot

    def counting_loader(fixture_path: Path) -> repository.RecordSnapshot:
        calls.append(fixture_path)
        return original(fixture_path)

    monkeypatch.setattr("api.main.load_snapshot", counting_loader)
    with api_client(path) as client:
        before = client.get("/api/records", params={"limit": 10, "page": 2}).content
        # Change and then delete the source file while the API is running.
        write_fixture(path, [make_record(99, timestamp(1))])
        middle = client.get("/api/records", params={"limit": 10, "page": 2}).content
        path.unlink()
        after = client.get("/api/records", params={"limit": 10, "page": 2}).content
        assert client.get("/health").status_code == 200
    assert before == middle == after
    assert len(calls) == 1


def test_fixture_is_not_read_when_the_app_is_created(tmp_path: Path) -> None:
    path = tmp_path / "records.jsonl"
    app = create_app(RmsFixture("test", path))  # file does not exist yet
    write_fixture(path, [make_record(1, timestamp(1))])
    with TestClient(app) as client:  # startup reads it now
        assert client.get("/health").status_code == 200


# --- OpenAPI documentation -------------------------------------------------------


def test_openapi_schema_documents_exactly_the_three_endpoints(
    client: TestClient,
) -> None:
    schema = client.get("/openapi.json").json()
    assert schema["info"]["title"] == "Aarohan Insurance RMS API (mock)"
    assert schema["info"]["version"]
    assert set(schema["paths"]) == {
        "/health",
        "/api/records",
        "/api/records/{document_id}",
    }
    parameters = {
        p["name"] for p in schema["paths"]["/api/records"]["get"]["parameters"]
    }
    assert parameters == {"page", "limit", "updated_from", "updated_before"}
    responses = schema["paths"]["/api/records"]["get"]["responses"]
    assert {"200", "422", "503"} <= set(responses)
    assert "RecordsPage" in schema["components"]["schemas"]
    assert "RmsRecord" in schema["components"]["schemas"]


@pytest.mark.parametrize("url", ["/docs", "/redoc"])
def test_documentation_pages_are_served(client: TestClient, url: str) -> None:
    response = client.get(url)
    assert response.status_code == 200
    assert "text/html" in response.headers["content-type"]
