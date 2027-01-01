"""Pydantic models: the RMS record contract, query parameters and responses.

Record values are validated strictly (no type coercion) when the fixture is
loaded, and then served exactly as they appear in the source file. Only the
fields the API itself depends on are structural:

* ``record_id``: unique non-empty string, the stable tie-breaker for paging.
* ``document_id``: non-empty string, the lookup key.
* ``last_updated``: UTC timestamp, the sort and filter key.

The other fields may hold business-quality faults on purpose, such as the
impossible retention date ``2027-02-30`` in the faulty fixture, or a
``legal_hold`` of ``"yes"``. They are kept as delivered so that downstream
Silver checks (architecture section 18) can detect them. Dates are therefore
strings, not ``date`` objects.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    StrictStr,
    model_validator,
)

MAX_LIMIT = 1000
DEFAULT_LIMIT = 100


def parse_utc_timestamp(value: Any) -> Any:
    """Parse an ISO 8601 timestamp that must be explicitly UTC.

    Accepts ``Z`` and ``+00:00``. Rejects dates without a time, naive
    timestamps, other offsets and non-ISO input such as Unix seconds.
    """
    if value is None or isinstance(value, datetime):
        return value
    if not isinstance(value, str) or "T" not in value.upper():
        raise ValueError(
            "expected an ISO 8601 UTC timestamp, e.g. 2026-01-31T00:00:00Z"
        )
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise ValueError("invalid ISO 8601 timestamp") from None
    if parsed.tzinfo is None:
        raise ValueError("timestamp must include a UTC offset (Z or +00:00)")
    if parsed.utcoffset() != timedelta(0):
        raise ValueError("timestamp must be UTC (Z or +00:00)")
    return parsed


UtcTimestamp = Annotated[datetime | None, BeforeValidator(parse_utc_timestamp)]


class RmsRecord(BaseModel):
    """One RMS registration (architecture section 3), as delivered by RMS."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    record_id: StrictStr = Field(min_length=1, description="Primary identifier")
    document_id: StrictStr = Field(
        min_length=1, description="DMS document this record registers"
    )
    retention_years: StrictInt | StrictStr | None = Field(
        description="Retention period in years. An integer in valid source data"
    )
    classification: StrictStr | None = Field(
        description="PUBLIC, INTERNAL, CONFIDENTIAL or RESTRICTED in valid data"
    )
    archive_status: StrictStr | None = Field(description="ACTIVE or ARCHIVED")
    legal_hold: StrictBool | StrictInt | StrictStr | None = Field(
        description="Boolean in valid source data; other values are served unchanged"
    )
    retention_start_date: StrictStr | None = Field(
        description="YYYY-MM-DD string, served unchanged even if not a real date"
    )
    retention_end_date: StrictStr | None = Field(
        description="YYYY-MM-DD string, served unchanged even if not a real date"
    )
    last_updated: StrictStr = Field(
        description="UTC timestamp, e.g. 2026-12-01T09:00:00.123456Z"
    )


class RecordsQuery(BaseModel):
    """Query parameters of GET /api/records. Unknown parameters are rejected."""

    model_config = ConfigDict(extra="forbid")

    page: int = Field(1, ge=1, description="Page number, starting at 1")
    limit: int = Field(
        DEFAULT_LIMIT, ge=1, le=MAX_LIMIT, description="Records per page (1-1000)"
    )
    updated_from: UtcTimestamp = Field(
        None,
        description="Inclusive lower bound on last_updated, UTC (Z or +00:00)",
        examples=["2026-01-01T00:00:00Z"],
    )
    updated_before: UtcTimestamp = Field(
        None,
        description="Exclusive upper bound on last_updated, UTC (Z or +00:00)",
        examples=["2026-07-01T00:00:00Z"],
    )

    @model_validator(mode="after")
    def check_range(self) -> RecordsQuery:
        if (
            self.updated_from is not None
            and self.updated_before is not None
            and self.updated_from >= self.updated_before
        ):
            raise ValueError("updated_from must be earlier than updated_before")
        return self


class RecordsPage(BaseModel):
    """One page of records, ordered by last_updated and then record_id."""

    items: list[RmsRecord]
    page: int = Field(description="The requested page")
    limit: int = Field(description="The requested page size")
    total: int = Field(description="Records matching the filters, over all pages")
    next_page: int | None = Field(description="Next page number, or null at the end")


class HealthResponse(BaseModel):
    status: Literal["ok"]
    profile: str | None = Field(
        description="Generator profile of the served fixture, e.g. small"
    )
    variant: str | None = Field(
        description="Variant of the served fixture: clean or faulty"
    )


class UnavailableResponse(BaseModel):
    status: Literal["unavailable"] = "unavailable"
    detail: str
    profile: str | None = None
    variant: str | None = None


class ErrorResponse(BaseModel):
    detail: str
