"""RMS extraction: paginated GET /api/records with bounded retries.

Client behaviour required by architecture section 14:

* Connection and read timeouts on every request. Redirects are not followed.
* Timeouts, HTTP 429 and transient 5xx responses (500, 502, 503, 504) are
  retried at most three times with increasing delays (1 s, 2 s, 4 s by
  default). ``Retry-After`` (seconds or an HTTP date) is honoured: the client
  waits at least that long, and fails instead of waiting longer than
  ``MAX_RETRY_AFTER_SECONDS``. Other errors fail at once.
* Before any page is read, ``/health`` must report ``status: ok`` and the
  exact fixture ``profile`` and ``variant`` requested, so records from another
  profile or variant are never extracted.
* Each page must be a JSON object with ``items``, ``page``, ``limit``,
  ``total`` and ``next_page``. The client stops with an error on a repeated
  page, a changed total, a page or limit that differs from the request, an
  invalid ``next_page``, a duplicated ``record_id`` across pages, or a final
  count that differs from ``total``. Partial results are never published.
* Items are written as received, one JSON object per line. Values are not
  converted or validated, so intentional source faults reach Silver unchanged.

Error messages name the page and status code but never the URL, which could
contain credentials.
"""

from __future__ import annotations

import json
import math
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import requests

from ingestion.batch import ExtractionError, HashingWriter

RECORDS_PATH = "/api/records"
HEALTH_PATH = "/health"
MIN_PAGE_SIZE = 1
MAX_PAGE_SIZE = 1000
DEFAULT_PAGE_SIZE = 1000
MAX_RETRIES = 3
DEFAULT_BACKOFF_SECONDS = 1.0
MAX_RETRY_AFTER_SECONDS = 60.0
DEFAULT_CONNECT_TIMEOUT = 5.0
DEFAULT_READ_TIMEOUT = 30.0
RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})
PAGE_KEYS = ("items", "page", "limit", "total", "next_page")
KNOWN_FIXTURE_NAMES = frozenset({"small", "scale", "clean", "faulty"})


class RmsExtractionError(ExtractionError):
    """The RMS API extraction failed or returned an inconsistent result."""


@dataclass
class RecordsExtract:
    dataset: str
    path: Path
    row_count: int
    sha256: str
    pages: int
    retries: int
    document_ids: list[str] = field(default_factory=list)


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def retry_after_seconds(
    header: str | None, now: datetime | None = None
) -> float | None:
    """Parse ``Retry-After``: delay seconds or an HTTP date. None if absent/invalid."""
    if header is None:
        return None
    text = header.strip()
    if text.isdigit():
        return float(text)
    try:
        moment = parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    current = now or datetime.now(UTC)
    return max(0.0, (moment - current).total_seconds())


class RecordsClient:
    """A small GET client for the RMS API with timeouts and bounded retries."""

    def __init__(
        self,
        base_url: str,
        session: requests.Session | None = None,
        *,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        read_timeout: float = DEFAULT_READ_TIMEOUT,
        backoff_seconds: float = DEFAULT_BACKOFF_SECONDS,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.session = session or requests.Session()
        self.timeout = (connect_timeout, read_timeout)
        self.backoff_seconds = backoff_seconds
        self.sleep = sleep
        self.retries = 0

    def _delay(self, retry_number: int, response: requests.Response | None) -> float:
        delay = self.backoff_seconds * (2 ** (retry_number - 1))
        if response is not None:
            requested = retry_after_seconds(response.headers.get("Retry-After"))
            if requested is not None:
                if requested > MAX_RETRY_AFTER_SECONDS:
                    raise RmsExtractionError(
                        f"RMS API asked to retry after {requested:.0f} s, more than "
                        f"the {MAX_RETRY_AFTER_SECONDS:.0f} s allowed"
                    )
                delay = max(delay, requested)
        return delay

    def get_json(self, path: str, params: dict[str, Any], what: str) -> Any:
        """GET one resource and return its JSON body, retrying transient failures."""
        url = f"{self.base_url}{path}"
        for attempt in range(MAX_RETRIES + 1):
            response: requests.Response | None = None
            reason: str
            try:
                response = self.session.get(
                    url,
                    params=params,
                    timeout=self.timeout,
                    allow_redirects=False,
                    headers={"Accept": "application/json"},
                )
            except requests.Timeout:
                reason = "timed out"
            except requests.RequestException as error:
                # The exception text contains the URL: report only its type.
                raise RmsExtractionError(
                    f"RMS API request for {what} failed ({type(error).__name__}); "
                    "is the API running and RECORDS_API_URL correct?"
                ) from None
            else:
                if response.status_code == 200:
                    try:
                        return response.json()
                    except ValueError:
                        raise RmsExtractionError(
                            f"RMS API returned invalid JSON for {what}"
                        ) from None
                if response.status_code not in RETRYABLE_STATUS:
                    raise RmsExtractionError(
                        f"RMS API returned HTTP {response.status_code} for {what}"
                    )
                reason = f"returned HTTP {response.status_code}"
            if attempt == MAX_RETRIES:
                raise RmsExtractionError(
                    f"RMS API {reason} for {what}; gave up after {MAX_RETRIES} retries"
                )
            self.retries += 1
            self.sleep(self._delay(attempt + 1, response))
        raise AssertionError("unreachable")  # pragma: no cover

    def check_health(self) -> dict[str, Any]:
        body = self.get_json(HEALTH_PATH, {}, "/health")
        if not isinstance(body, dict) or body.get("status") != "ok":
            raise RmsExtractionError("RMS API /health did not report status ok")
        return body

    def check_fixture(self, profile: str, variant: str) -> None:
        """Refuse an API that serves another profile or variant than requested."""
        body = self.check_health()
        served = (body.get("profile"), body.get("variant"))
        if served == (profile, variant):
            return
        if not all(isinstance(value, str) for value in served):
            raise RmsExtractionError(
                "RMS API /health does not report its fixture profile and variant; "
                f"expected {profile}/{variant}"
            )
        # Only known names are echoed; anything else is reported as "other".
        shown = "/".join(
            value if value in KNOWN_FIXTURE_NAMES else "other"
            for value in served  # type: ignore[misc]
        )
        raise RmsExtractionError(
            f"RMS API serves fixture {shown}, but {profile}/{variant} was requested. "
            f"Restart it with RMS_PROFILE={profile} RMS_VARIANT={variant}"
        )


def _validate_page(
    body: Any, requested_page: int, page_size: int, expected_total: int | None
) -> tuple[list[Any], int, int | None]:
    where = f"page {requested_page}"
    if not isinstance(body, dict):
        raise RmsExtractionError(f"RMS API {where} is not a JSON object")
    missing = [key for key in PAGE_KEYS if key not in body]
    if missing:
        raise RmsExtractionError(
            f"RMS API {where} is missing keys: {', '.join(missing)}"
        )
    items, page, limit = body["items"], body["page"], body["limit"]
    total, next_page = body["total"], body["next_page"]
    if not isinstance(items, list) or not all(isinstance(i, dict) for i in items):
        raise RmsExtractionError(f"RMS API {where}: items must be a list of objects")
    if not _is_int(total) or total < 0:
        raise RmsExtractionError(f"RMS API {where}: total must be an integer >= 0")
    if expected_total is not None and total != expected_total:
        raise RmsExtractionError(
            f"RMS API total changed from {expected_total} to {total} at {where}"
        )
    if page != requested_page or not _is_int(page):
        raise RmsExtractionError(
            f"RMS API returned page {page!r} when page {requested_page} was requested"
        )
    if limit != page_size or not _is_int(limit):
        raise RmsExtractionError(
            f"RMS API {where}: limit {limit!r} differs from the requested {page_size}"
        )
    if len(items) > page_size:
        raise RmsExtractionError(f"RMS API {where} has more items than the limit")
    if next_page is not None and (not _is_int(next_page) or next_page != page + 1):
        raise RmsExtractionError(f"RMS API {where}: invalid next_page {next_page!r}")
    return items, total, next_page


def extract_records(
    client: RecordsClient, target: Path, page_size: int = DEFAULT_PAGE_SIZE
) -> RecordsExtract:
    """Read every page into ``target``. Raises on any inconsistency."""
    if not MIN_PAGE_SIZE <= page_size <= MAX_PAGE_SIZE:
        raise ValueError(
            f"page_size must be between {MIN_PAGE_SIZE} and {MAX_PAGE_SIZE}"
        )
    client.check_health()
    seen_pages: set[int] = set()
    seen_record_ids: set[str] = set()
    document_ids: list[str] = []
    total: int | None = None
    count = 0
    page = 1
    with HashingWriter(target) as writer:
        while True:
            if page in seen_pages:
                raise RmsExtractionError(f"RMS API repeated page {page}")
            seen_pages.add(page)
            body = client.get_json(
                RECORDS_PATH, {"page": page, "limit": page_size}, f"page {page}"
            )
            items, total, next_page = _validate_page(body, page, page_size, total)
            max_pages = max(1, math.ceil(total / page_size))
            for item in items:
                record_id = item.get("record_id")
                if isinstance(record_id, str):
                    if record_id in seen_record_ids:
                        raise RmsExtractionError(
                            f"RMS API returned record {record_id} twice "
                            f"(page {page}): pages overlap"
                        )
                    seen_record_ids.add(record_id)
                document_id = item.get("document_id")
                if isinstance(document_id, str):
                    document_ids.append(document_id)
                line = json.dumps(item, ensure_ascii=False, separators=(",", ":"))
                writer.write(line.encode("utf-8") + b"\n")
            count += len(items)
            if count > total:
                raise RmsExtractionError(
                    f"RMS API returned {count} records, more than total {total}"
                )
            if next_page is None:
                break
            if len(items) != page_size:
                raise RmsExtractionError(
                    f"RMS API page {page} is short ({len(items)} of {page_size}) "
                    "but next_page is not null"
                )
            if next_page > max_pages:
                raise RmsExtractionError(
                    f"RMS API next_page {next_page} is beyond the last page {max_pages}"
                )
            page = next_page
        sha256 = writer.sha256
    if count != total:
        raise RmsExtractionError(
            f"RMS API extraction is incomplete: {count} of {total} records"
        )
    return RecordsExtract(
        "records", target, count, sha256, len(seen_pages), client.retries, document_ids
    )
