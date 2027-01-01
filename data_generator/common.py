"""Shared helpers: deterministic randomness, identifiers and date handling.

Everything here is pure: no file access, no clock, no network.
"""

from __future__ import annotations

import hashlib
import random
from datetime import date, datetime, time, timedelta

# UTC timestamps at every file boundary (architecture section 12), always with
# microseconds so that DATETIME(6) values round-trip exactly.
TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"
ONE_MICROSECOND = timedelta(microseconds=1)


def derive_seed(seed: int, stream: str, index: int = 0) -> int:
    """Return a stable 64-bit seed for one named random stream.

    A hash is used instead of Python's ``hash()``, which changes between
    interpreter runs. Each document gets its own stream, so the values of one
    document never depend on how many documents were generated before it or on
    the chunk size.
    """
    digest = hashlib.sha256(f"{seed}:{stream}:{index}".encode()).digest()
    return int.from_bytes(digest[:8], "big")


def entity_rng(seed: int, stream: str, index: int = 0) -> random.Random:
    """Return an independent random generator for one entity or stream."""
    return random.Random(derive_seed(seed, stream, index))


def make_id(prefix: str, number: int, width: int) -> str:
    """Return a zero-padded string identifier, e.g. ``make_id("DOC", 7, 6)``."""
    return f"{prefix}{number:0{width}d}"


def reference_datetime(reference_date: date) -> datetime:
    """Start of the reference date in UTC. Every generated event is earlier."""
    return datetime.combine(reference_date, time.min)


def random_datetime(rng: random.Random, start: datetime, end: datetime) -> datetime:
    """Return a datetime in ``[start, end)`` with microsecond resolution."""
    span = (end - start) // ONE_MICROSECOND
    if span <= 0:
        raise ValueError(f"Empty time window: {start} to {end}")
    return start + timedelta(microseconds=rng.randrange(span))


def strictly_increasing(values: list[datetime]) -> list[datetime]:
    """Return sorted values nudged by a microsecond where two are equal."""
    result: list[datetime] = []
    for value in sorted(values):
        if result and value <= result[-1]:
            value = result[-1] + ONE_MICROSECOND
        result.append(value)
    return result


def add_years(value: date, years: int) -> date:
    """Add calendar years. 29 February becomes 28 February in non-leap years."""
    try:
        return value.replace(year=value.year + years)
    except ValueError:
        return value.replace(year=value.year + years, day=28)


def format_timestamp(value: datetime) -> str:
    return value.strftime(TIMESTAMP_FORMAT)


def parse_timestamp(text: str) -> datetime:
    return datetime.strptime(text, TIMESTAMP_FORMAT)
