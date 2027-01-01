"""Load the RMS fixture once into an immutable, pre-sorted snapshot.

The snapshot keeps each record's original JSON text, so the API serves source
values byte for byte. Records are sorted once by (last_updated, record_id);
timestamp filters then use binary search, so requests never sort.

Structural problems make the whole fixture unusable (the API reports 503):
unreadable file, invalid UTF-8 or JSON, a line that is not an object, missing
or unexpected fields, wrong value types, an unusable ``last_updated`` or a
duplicate ``record_id``. Business-quality faults in other fields are kept.
"""

from __future__ import annotations

import json
from bisect import bisect_left
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any

from pydantic import ValidationError

from api.models import RmsRecord, parse_utc_timestamp


class FixtureUnavailableError(RuntimeError):
    """The configured fixture is missing or structurally unusable."""


@dataclass(frozen=True)
class RecordSnapshot:
    """An immutable view of one records file."""

    lines: tuple[str, ...]  # original JSON objects, in sorted order
    timestamps: tuple[datetime, ...]  # parsed last_updated, same order
    by_document: MappingProxyType[str, tuple[int, ...]]

    def __len__(self) -> int:
        return len(self.lines)

    def window(
        self, updated_from: datetime | None, updated_before: datetime | None
    ) -> tuple[int, int]:
        """Index range of records with updated_from <= last_updated < updated_before."""
        start = (
            0 if updated_from is None else bisect_left(self.timestamps, updated_from)
        )
        end = (
            len(self.lines)
            if updated_before is None
            else bisect_left(self.timestamps, updated_before)
        )
        return start, max(start, end)

    def page(
        self,
        page: int,
        limit: int,
        updated_from: datetime | None = None,
        updated_before: datetime | None = None,
    ) -> tuple[tuple[str, ...], int, int | None]:
        """Return (record lines, total after filtering, next page or None)."""
        start, end = self.window(updated_from, updated_before)
        total = end - start
        first = start + (page - 1) * limit
        items = self.lines[first : min(first + limit, end)] if first < end else ()
        next_page = page + 1 if page * limit < total else None
        return items, total, next_page

    def for_document(self, document_id: str) -> tuple[str, ...]:
        return tuple(self.lines[i] for i in self.by_document.get(document_id, ()))


def _validate_line(text: str, line_number: int) -> tuple[datetime, str, str]:
    try:
        raw: Any = json.loads(text)
    except json.JSONDecodeError:
        raise FixtureUnavailableError(f"line {line_number}: invalid JSON") from None
    if not isinstance(raw, dict):
        raise FixtureUnavailableError(f"line {line_number}: not a JSON object")
    try:
        record = RmsRecord.model_validate(raw)
    except ValidationError as error:
        fields = sorted({".".join(map(str, e["loc"])) for e in error.errors()})
        raise FixtureUnavailableError(
            f"line {line_number}: invalid structure in {', '.join(fields)}"
        ) from None
    try:
        timestamp = parse_utc_timestamp(record.last_updated)
    except ValueError:
        raise FixtureUnavailableError(
            f"line {line_number}: last_updated is not a UTC timestamp"
        ) from None
    return timestamp, record.record_id, record.document_id


def load_snapshot(path: Path) -> RecordSnapshot:
    """Read and validate the whole file, then sort it once."""
    if not path.is_file():
        raise FixtureUnavailableError("records fixture file not found")
    entries: list[tuple[datetime, str, str, str]] = []
    seen_ids: set[str] = set()
    try:
        with path.open(encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):
                text = line.strip()
                if not text:
                    continue  # tolerate blank lines, as the generator's counter does
                timestamp, record_id, document_id = _validate_line(text, line_number)
                if record_id in seen_ids:
                    raise FixtureUnavailableError(
                        f"line {line_number}: duplicate record_id"
                    )
                seen_ids.add(record_id)
                entries.append((timestamp, record_id, document_id, text))
    except UnicodeDecodeError:
        raise FixtureUnavailableError("records fixture is not valid UTF-8") from None
    except OSError:
        raise FixtureUnavailableError("records fixture could not be read") from None

    # record_id is unique, so this order is total and deterministic, including
    # records updated at exactly the same microsecond.
    entries.sort(key=lambda entry: (entry[0], entry[1]))
    index: dict[str, list[int]] = {}
    for position, (_, _, document_id, _) in enumerate(entries):
        index.setdefault(document_id, []).append(position)
    return RecordSnapshot(
        lines=tuple(entry[3] for entry in entries),
        timestamps=tuple(entry[0] for entry in entries),
        by_document=MappingProxyType(
            {document_id: tuple(positions) for document_id, positions in index.items()}
        ),
    )
