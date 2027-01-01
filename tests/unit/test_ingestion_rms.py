"""RMS API client: pagination, retries, Retry-After and consistency checks.

Responses come from a scripted fake session; no server or network is used.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from pathlib import Path

import pytest
import requests

from ingestion.rms import (
    MAX_RETRIES,
    RecordsClient,
    RmsExtractionError,
    extract_records,
    retry_after_seconds,
)
from tests.unit.ingestion_support import (
    API_URL,
    SYNTHETIC_TOKEN,
    ScriptedSession,
    healthy,
    make_response,
    no_sleep,
    page_body,
    paged_script,
    record,
)

RECORDS = [record(number) for number in range(1, 8)]  # 7 records


def client_for(script: dict, sleeps: list[float] | None = None, **kwargs):
    session = ScriptedSession(script)
    sleep = sleeps.append if sleeps is not None else no_sleep
    return RecordsClient(API_URL, session, sleep=sleep, **kwargs), session  # type: ignore[arg-type]


def lines(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text("utf-8").splitlines()]


def page_calls(session: ScriptedSession) -> list[int]:
    return [call["params"]["page"] for call in session.calls if call["params"]]


# --- Pagination --------------------------------------------------------------


@pytest.mark.parametrize(
    ("limit", "pages"), [(1, 7), (2, 4), (3, 3), (7, 1), (1000, 1)]
)
def test_reads_every_page_until_next_page_is_null(
    tmp_path: Path, limit: int, pages: int
) -> None:
    client, session = client_for(paged_script(RECORDS, limit))
    result = extract_records(client, tmp_path / "records.jsonl", page_size=limit)
    assert result.row_count == 7 and result.pages == pages
    assert lines(tmp_path / "records.jsonl") == RECORDS
    assert page_calls(session) == list(range(1, pages + 1))
    assert all(call["params"].get("limit", limit) == limit for call in session.calls)


def test_health_is_checked_first_and_requests_use_timeouts(tmp_path: Path) -> None:
    client, session = client_for(
        paged_script(RECORDS, 7), connect_timeout=2.5, read_timeout=9.0
    )
    extract_records(client, tmp_path / "records.jsonl", page_size=7)
    assert session.calls[0]["url"] == f"{API_URL}/health"
    assert session.calls[1]["url"] == f"{API_URL}/api/records"
    for call in session.calls:
        assert call["timeout"] == (2.5, 9.0)
        assert call["allow_redirects"] is False


def test_items_are_written_unchanged_one_object_per_line(tmp_path: Path) -> None:
    odd = {
        "record_id": "REC000001",
        "document_id": "DOC000001",
        "retention_years": "7",  # wrong type in the source: kept as a string
        "classification": None,
        "archive_status": "archived",
        "legal_hold": "yes",
        "retention_start_date": "2024-01-01",
        "retention_end_date": "2027-02-30",  # impossible date: kept
        "last_updated": "2024-01-02T03:04:05.000006Z",
        "comment": "Ünïcødé ✓",
    }
    client, _ = client_for(paged_script([odd], 10))
    extract_records(client, tmp_path / "records.jsonl", page_size=10)
    text = (tmp_path / "records.jsonl").read_text("utf-8")
    assert text == json.dumps(odd, ensure_ascii=False, separators=(",", ":")) + "\n"


def test_sha256_matches_the_written_bytes(tmp_path: Path) -> None:
    import hashlib

    client, _ = client_for(paged_script(RECORDS, 3))
    result = extract_records(client, tmp_path / "records.jsonl", page_size=3)
    data = (tmp_path / "records.jsonl").read_bytes()
    assert result.sha256 == hashlib.sha256(data).hexdigest()


def test_empty_source_returns_zero_records(tmp_path: Path) -> None:
    client, _ = client_for(paged_script([], 5))
    result = extract_records(client, tmp_path / "records.jsonl", page_size=5)
    assert result.row_count == 0 and result.pages == 1


@pytest.mark.parametrize("page_size", [0, -1, 1001])
def test_page_size_outside_1_to_1000_is_refused(tmp_path: Path, page_size: int) -> None:
    client, session = client_for(paged_script(RECORDS, 7))
    with pytest.raises(ValueError, match="between 1 and 1000"):
        extract_records(client, tmp_path / "records.jsonl", page_size=page_size)
    assert session.calls == []


# --- Retries -----------------------------------------------------------------


@pytest.mark.parametrize(
    "failure",
    [
        requests.ConnectTimeout(),
        requests.ReadTimeout(),
        make_response(429, {"detail": "slow down"}),
        make_response(500, {"detail": "error"}),
        make_response(502, {}),
        make_response(503, {}),
        make_response(504, {}),
    ],
    ids=["connect-timeout", "read-timeout", "429", "500", "502", "503", "504"],
)
def test_transient_failures_are_retried_with_increasing_delays(
    tmp_path: Path, failure
) -> None:
    script = paged_script(RECORDS, 7)
    script[1] = [failure, failure, failure, script[1][0]]
    sleeps: list[float] = []
    client, session = client_for(script, sleeps)
    result = extract_records(client, tmp_path / "records.jsonl", page_size=7)
    assert result.row_count == 7 and result.retries == 3
    assert sleeps == [1.0, 2.0, 4.0]
    assert page_calls(session) == [1, 1, 1, 1]


def test_gives_up_after_three_retries(tmp_path: Path) -> None:
    script = paged_script(RECORDS, 7)
    script[1] = [make_response(503, {})]
    sleeps: list[float] = []
    client, session = client_for(script, sleeps)
    with pytest.raises(RmsExtractionError, match="gave up after 3 retries"):
        extract_records(client, tmp_path / "records.jsonl", page_size=7)
    assert len(page_calls(session)) == MAX_RETRIES + 1
    assert sleeps == [1.0, 2.0, 4.0]


def test_timeouts_exhausted_fail_clearly(tmp_path: Path) -> None:
    script = paged_script(RECORDS, 7)
    script[1] = [requests.ReadTimeout()]
    client, _ = client_for(script)
    with pytest.raises(RmsExtractionError, match="timed out for page 1"):
        extract_records(client, tmp_path / "records.jsonl", page_size=7)


def test_retry_after_seconds_is_honoured(tmp_path: Path) -> None:
    script = paged_script(RECORDS, 7)
    script[1] = [make_response(429, {}, {"Retry-After": "7"}), script[1][0]]
    sleeps: list[float] = []
    client, _ = client_for(script, sleeps)
    extract_records(client, tmp_path / "records.jsonl", page_size=7)
    assert sleeps == [7.0]


def test_retry_after_never_shortens_the_backoff(tmp_path: Path) -> None:
    script = paged_script(RECORDS, 7)
    busy = make_response(503, {}, {"Retry-After": "0"})
    script[1] = [busy, busy, script[1][0]]
    sleeps: list[float] = []
    client, _ = client_for(script, sleeps)
    extract_records(client, tmp_path / "records.jsonl", page_size=7)
    assert sleeps == [1.0, 2.0]


def test_retry_after_http_date_is_honoured() -> None:
    now = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)
    header = format_datetime(now + timedelta(seconds=30), usegmt=True)
    assert retry_after_seconds(header, now) == 30.0
    past = format_datetime(now - timedelta(seconds=30), usegmt=True)
    assert retry_after_seconds(past, now) == 0.0
    assert retry_after_seconds("soon", now) is None
    assert retry_after_seconds(None, now) is None


def test_excessive_retry_after_fails_instead_of_waiting(tmp_path: Path) -> None:
    script = paged_script(RECORDS, 7)
    script[1] = [make_response(429, {}, {"Retry-After": "3600"})]
    sleeps: list[float] = []
    client, _ = client_for(script, sleeps)
    with pytest.raises(RmsExtractionError, match="more than the 60 s allowed"):
        extract_records(client, tmp_path / "records.jsonl", page_size=7)
    assert sleeps == []


@pytest.mark.parametrize("status", [400, 401, 403, 404, 422, 501, 301])
def test_non_transient_errors_fail_without_retry(tmp_path: Path, status: int) -> None:
    script = paged_script(RECORDS, 7)
    script[1] = [make_response(status, {"detail": "no"})]
    sleeps: list[float] = []
    client, session = client_for(script, sleeps)
    with pytest.raises(RmsExtractionError, match=f"HTTP {status} for page 1"):
        extract_records(client, tmp_path / "records.jsonl", page_size=7)
    assert sleeps == [] and page_calls(session) == [1]


def test_connection_errors_are_sanitized(tmp_path: Path) -> None:
    url = f"http://apiuser:{SYNTHETIC_TOKEN}@127.0.0.1:8000"
    error = requests.ConnectionError(f"Max retries exceeded with url: {url}/health")
    client, _ = client_for({"health": [error]})
    with pytest.raises(RmsExtractionError) as caught:
        extract_records(client, tmp_path / "records.jsonl", page_size=7)
    message = str(caught.value)
    assert "ConnectionError" in message and "is the API running" in message
    assert SYNTHETIC_TOKEN not in message and "apiuser" not in message
    assert caught.value.__cause__ is None and caught.value.__suppress_context__


def test_unhealthy_api_is_refused(tmp_path: Path) -> None:
    client, _ = client_for({"health": [make_response(200, {"status": "starting"})]})
    with pytest.raises(RmsExtractionError, match="did not report status ok"):
        extract_records(client, tmp_path / "records.jsonl", page_size=7)


def test_invalid_json_is_refused(tmp_path: Path) -> None:
    script = paged_script(RECORDS, 7)
    script[1] = [make_response(200, raw=b"<html>not json</html>")]
    client, _ = client_for(script)
    with pytest.raises(RmsExtractionError, match="invalid JSON for page 1"):
        extract_records(client, tmp_path / "records.jsonl", page_size=7)


# --- Inconsistent pagination ------------------------------------------------


def scripted(pages: dict[int, dict]) -> dict:
    script: dict = {"health": [healthy()]}
    for number, body in pages.items():
        script[number] = [make_response(200, body)]
    return script


@pytest.mark.parametrize("key", ["items", "page", "limit", "total", "next_page"])
def test_missing_response_keys_are_refused(tmp_path: Path, key: str) -> None:
    body = page_body(RECORDS, 1, 7, 7, None)
    del body[key]
    client, _ = client_for(scripted({1: body}))
    with pytest.raises(RmsExtractionError, match=f"missing keys: {key}"):
        extract_records(client, tmp_path / "records.jsonl", page_size=7)


def test_non_object_page_is_refused(tmp_path: Path) -> None:
    client, _ = client_for({"health": [healthy()], 1: [make_response(200, [1, 2])]})
    with pytest.raises(RmsExtractionError, match="is not a JSON object"):
        extract_records(client, tmp_path / "records.jsonl", page_size=7)


def test_changed_total_is_refused(tmp_path: Path) -> None:
    client, _ = client_for(
        scripted(
            {
                1: page_body(RECORDS[:3], 1, 3, 7, 2),
                2: page_body(RECORDS[3:6], 2, 3, 8, 3),
            }
        )
    )
    with pytest.raises(RmsExtractionError, match="total changed from 7 to 8 at page 2"):
        extract_records(client, tmp_path / "records.jsonl", page_size=3)


def test_repeated_page_is_refused(tmp_path: Path) -> None:
    # The server answers page 2 with page 1 again.
    client, _ = client_for(
        scripted(
            {
                1: page_body(RECORDS[:3], 1, 3, 7, 2),
                2: page_body(RECORDS[:3], 1, 3, 7, 2),
            }
        )
    )
    with pytest.raises(RmsExtractionError, match="returned page 1 when page 2"):
        extract_records(client, tmp_path / "records.jsonl", page_size=3)


def test_overlapping_pages_are_refused(tmp_path: Path) -> None:
    # Correct page labels, but page 2 repeats records from page 1.
    client, _ = client_for(
        scripted(
            {
                1: page_body(RECORDS[:3], 1, 3, 7, 2),
                2: page_body(RECORDS[2:5], 2, 3, 7, 3),
            }
        )
    )
    with pytest.raises(RmsExtractionError, match="REC000003 twice"):
        extract_records(client, tmp_path / "records.jsonl", page_size=3)


@pytest.mark.parametrize("next_page", [1, 3, "2", 2.0, True])
def test_invalid_next_page_is_refused(tmp_path: Path, next_page) -> None:
    client, _ = client_for(scripted({1: page_body(RECORDS[:3], 1, 3, 7, next_page)}))
    with pytest.raises(RmsExtractionError, match="invalid next_page"):
        extract_records(client, tmp_path / "records.jsonl", page_size=3)


def test_next_page_beyond_the_last_page_is_refused(tmp_path: Path) -> None:
    client, _ = client_for(
        scripted(
            {
                1: page_body(RECORDS[:3], 1, 3, 6, 2),
                2: page_body(RECORDS[3:6], 2, 3, 6, 3),
            }
        )
    )
    with pytest.raises(RmsExtractionError, match="beyond the last page 2"):
        extract_records(client, tmp_path / "records.jsonl", page_size=3)


def test_short_page_with_next_page_is_refused(tmp_path: Path) -> None:
    client, _ = client_for(scripted({1: page_body(RECORDS[:2], 1, 3, 7, 2)}))
    with pytest.raises(RmsExtractionError, match="is short"):
        extract_records(client, tmp_path / "records.jsonl", page_size=3)


def test_incomplete_extraction_is_refused(tmp_path: Path) -> None:
    # next_page is null after 6 of 7 records.
    client, _ = client_for(
        scripted(
            {
                1: page_body(RECORDS[:3], 1, 3, 7, 2),
                2: page_body(RECORDS[3:6], 2, 3, 7, None),
            }
        )
    )
    with pytest.raises(RmsExtractionError, match="incomplete: 6 of 7 records"):
        extract_records(client, tmp_path / "records.jsonl", page_size=3)


def test_more_records_than_total_is_refused(tmp_path: Path) -> None:
    client, _ = client_for(scripted({1: page_body(RECORDS[:3], 1, 3, 2, None)}))
    with pytest.raises(RmsExtractionError, match="more than total 2"):
        extract_records(client, tmp_path / "records.jsonl", page_size=3)


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"limit": 5}, "limit 5 differs from the requested 3"),
        ({"items": "none"}, "items must be a list of objects"),
        ({"items": [1, 2, 3]}, "items must be a list of objects"),
        ({"total": -1}, "total must be an integer"),
        ({"total": "7"}, "total must be an integer"),
        ({"items": RECORDS[:4]}, "more items than the limit"),
    ],
)
def test_invalid_page_fields_are_refused(
    tmp_path: Path, change: dict, message: str
) -> None:
    body = page_body(RECORDS[:3], 1, 3, 7, 2) | change
    client, _ = client_for(scripted({1: body}))
    with pytest.raises(RmsExtractionError, match=message):
        extract_records(client, tmp_path / "records.jsonl", page_size=3)


# --- Fixture identity ----------------------------------------------------------


def test_fixture_identity_matches() -> None:
    client, session = client_for({"health": [healthy("small", "faulty")]})
    client.check_fixture("small", "faulty")
    assert [call["url"] for call in session.calls] == [f"{API_URL}/health"]


@pytest.mark.parametrize(
    ("body", "message"),
    [
        (
            {"status": "ok", "profile": "small", "variant": "clean"},
            "serves fixture small/clean, but small/faulty was requested",
        ),
        (
            {"status": "ok", "profile": "scale", "variant": "faulty"},
            "serves fixture scale/faulty, but small/faulty was requested",
        ),
        ({"status": "ok"}, "does not report its fixture profile and variant"),
        (
            {"status": "ok", "profile": None, "variant": "faulty"},
            "does not report its fixture profile and variant",
        ),
        ({"status": "ok", "profile": 1, "variant": 2}, "does not report"),
        ({"status": "starting", "profile": "small"}, "did not report status ok"),
    ],
)
def test_fixture_identity_mismatch_is_refused(body: dict, message: str) -> None:
    client, _ = client_for({"health": [make_response(200, body)]})
    with pytest.raises(RmsExtractionError, match=message):
        client.check_fixture("small", "faulty")


def test_unknown_fixture_names_are_not_echoed() -> None:
    body = {"status": "ok", "profile": "<unexpected text>", "variant": "faulty"}
    client, _ = client_for({"health": [make_response(200, body)]})
    with pytest.raises(RmsExtractionError) as caught:
        client.check_fixture("small", "faulty")
    assert "other/faulty" in str(caught.value)
    assert "<unexpected text>" not in str(caught.value)


def test_fixture_identity_check_retries_a_busy_api() -> None:
    sleeps: list[float] = []
    client, _ = client_for(
        {"health": [make_response(503, {}), healthy("small", "clean")]}, sleeps
    )
    client.check_fixture("small", "clean")
    assert sleeps == [1.0]
