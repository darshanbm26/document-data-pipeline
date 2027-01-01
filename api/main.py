"""FastAPI application: the fictional Records Management System (RMS).

The API stands in for an independent upstream system that the T5 extractor
will read over local HTTP (architecture sections 2 and 14). It serves one
immutable snapshot of a generated records file:

* The fixture is loaded once, when the application starts, not at import.
* If the fixture is missing or structurally unusable, the application still
  starts, ``/health`` reports 503, and the record endpoints return 503.
* Records are served exactly as delivered, including intentional
  business-quality faults.
* ``/health`` reports the fixture's profile and variant next to ``status``,
  so the extractor can confirm it reads the intended source snapshot.

Client-side responsibilities (retries, 429 and Retry-After handling, repeated
page or changed total detection, manifests) belong to the T5 extractor.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Any

from fastapi import FastAPI, HTTPException, Path, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response

from api.models import (
    ErrorResponse,
    HealthResponse,
    RecordsPage,
    RecordsQuery,
    RmsRecord,
    UnavailableResponse,
)
from api.repository import FixtureUnavailableError, RecordSnapshot, load_snapshot
from api.settings import RmsFixture, get_rms_fixture

logger = logging.getLogger(__name__)

API_VERSION = "1.0.0"
UNAVAILABLE_DETAIL = "The RMS records fixture is not available"
DESCRIPTION = """\
Mock **Records Management System (RMS)** of the fictional Aarohan Insurance.
All data is synthetic.

It serves one immutable snapshot of generated RMS records. Records are ordered by
`last_updated` and then `record_id`, so pages are stable. Timestamp filters apply
before pagination: `updated_from <= last_updated < updated_before`, in UTC.

Source values are served unchanged, including intentional data-quality faults,
for downstream detection.
"""
JSON_MEDIA_TYPE = "application/json"

HEALTH_UNAVAILABLE: dict[int | str, dict[str, Any]] = {
    503: {"model": UnavailableResponse, "description": "Fixture unavailable"}
}
RECORDS_UNAVAILABLE: dict[int | str, dict[str, Any]] = {
    503: {"model": ErrorResponse, "description": "Fixture unavailable"}
}


def _json_array(lines: tuple[str, ...]) -> str:
    return "[" + ",".join(lines) + "]"


def _snapshot(request: Request) -> RecordSnapshot:
    snapshot: RecordSnapshot | None = request.app.state.snapshot
    if snapshot is None:
        raise HTTPException(status_code=503, detail=UNAVAILABLE_DETAIL)
    return snapshot


def create_app(fixture: RmsFixture | None = None) -> FastAPI:
    """Build the application. Without an argument, read the configured fixture.

    Tests pass a fixture that points at a temporary file.
    """
    if fixture is None:
        fixture = get_rms_fixture()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.snapshot = None
        try:
            app.state.snapshot = load_snapshot(fixture.path)
        except FixtureUnavailableError as error:
            # The reason goes to the server log only, never to API clients.
            logger.error("RMS fixture %s unavailable: %s", fixture.label, error)
        else:
            logger.info(
                "Serving %d RMS records from fixture %s",
                len(app.state.snapshot),
                fixture.label,
            )
        yield

    app = FastAPI(
        title="Aarohan Insurance RMS API (mock)",
        description=DESCRIPTION,
        version=API_VERSION,
        lifespan=lifespan,
    )

    @app.exception_handler(RequestValidationError)
    async def validation_error(
        request: Request, error: RequestValidationError
    ) -> JSONResponse:
        # Keep location, message and type; drop echoed input and internals.
        details = [
            {key: item[key] for key in ("loc", "msg", "type") if key in item}
            for item in error.errors()
        ]
        return JSONResponse(status_code=422, content={"detail": details})

    @app.get(
        "/health",
        summary="Report whether the records fixture is loaded",
        response_model=HealthResponse,
        responses=HEALTH_UNAVAILABLE,
    )
    def health(request: Request) -> Any:
        if request.app.state.snapshot is None:
            return JSONResponse(
                status_code=503,
                content=UnavailableResponse(
                    detail=UNAVAILABLE_DETAIL,
                    profile=fixture.profile,
                    variant=fixture.variant,
                ).model_dump(),
            )
        return HealthResponse(
            status="ok", profile=fixture.profile, variant=fixture.variant
        )

    @app.get(
        "/api/records",
        summary="List records, one page at a time",
        description=(
            "Records ordered by `last_updated`, then `record_id`. Filters apply "
            "before pagination and `total` counts filtered records. A page beyond "
            "the last one returns no items and a null `next_page`."
        ),
        response_model=None,
        responses={
            200: {"model": RecordsPage, "description": "One page of records"},
            422: {"description": "Invalid query parameter"},
            **RECORDS_UNAVAILABLE,
        },
    )
    def list_records(
        request: Request, query: Annotated[RecordsQuery, Query()]
    ) -> Response:
        snapshot = _snapshot(request)
        lines, total, next_page = snapshot.page(
            query.page, query.limit, query.updated_from, query.updated_before
        )
        # Items are the original source JSON, so values are never re-encoded.
        body = (
            f'{{"items":{_json_array(lines)},"page":{query.page},'
            f'"limit":{query.limit},"total":{total},'
            f'"next_page":{"null" if next_page is None else next_page}}}'
        )
        return Response(content=body, media_type=JSON_MEDIA_TYPE)

    @app.get(
        "/api/records/{document_id}",
        summary="Get the record registered for one document",
        response_model=None,
        responses={
            200: {"model": RmsRecord, "description": "The document's record"},
            404: {"model": ErrorResponse, "description": "No record for the document"},
            409: {
                "model": ErrorResponse,
                "description": "The source holds more than one record for the document",
            },
            422: {"description": "Invalid document_id"},
            **RECORDS_UNAVAILABLE,
        },
    )
    def get_record(
        request: Request,
        document_id: Annotated[
            str,
            Path(
                min_length=1,
                max_length=20,
                description="DMS document_id (not record_id), e.g. DOC000001",
            ),
        ],
    ) -> Response:
        matches = _snapshot(request).for_document(document_id)
        if not matches:
            raise HTTPException(status_code=404, detail="No record for this document")
        if len(matches) > 1:
            # A duplicate registration is a source fault: report it, don't pick one.
            raise HTTPException(
                status_code=409, detail="More than one record for this document"
            )
        return Response(content=matches[0], media_type=JSON_MEDIA_TYPE)

    return app
