"""Generator profiles and defaults (architecture sections 3, 4, 9 and 13).

Counts are exact volumes of the clean fixture, before fault injection.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

DEFAULT_SEED = 42
# The first demo's reporting date (section 9). Generated values never use the
# system clock: every date is derived from this explicit reference date.
DEFAULT_REFERENCE_DATE = date(2026, 12, 30)
DEFAULT_CHUNK_SIZE = 1000

# Source datasets in dependency order: parents before children.
DATASETS = (
    "departments",
    "employees",
    "documents",
    "document_versions",
    "records",
    "document_activities",
)
# The first demo needs only these three inputs (section 9).
DEMO_DATASETS = ("departments", "employees", "documents")


@dataclass(frozen=True)
class Profile:
    """A named set of exact dataset volumes."""

    name: str
    counts: dict[str, int] = field(default_factory=dict)

    @property
    def is_demo(self) -> bool:
        return self.name == "demo"

    @property
    def datasets(self) -> tuple[str, ...]:
        return DEMO_DATASETS if self.is_demo else DATASETS


PROFILES: dict[str, Profile] = {
    # The demo fixture is fixed row by row in data_generator/demo.py.
    "demo": Profile("demo", {"departments": 2, "employees": 3, "documents": 4}),
    "small": Profile(
        "small",
        {
            "departments": 10,
            "employees": 100,
            "documents": 1_000,
            "document_versions": 2_500,
            "records": 1_000,
            "document_activities": 5_000,
        },
    ),
    "scale": Profile(
        "scale",
        {
            "departments": 50,
            "employees": 5_000,
            "documents": 100_000,
            "document_versions": 250_000,
            "records": 100_000,
            "document_activities": 500_000,
        },
    ),
}


def get_profile(name: str) -> Profile:
    try:
        return PROFILES[name]
    except KeyError:
        choices = ", ".join(PROFILES)
        raise ValueError(
            f"Unknown profile {name!r}; choose one of: {choices}"
        ) from None
