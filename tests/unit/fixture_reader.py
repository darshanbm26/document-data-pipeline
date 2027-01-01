"""Read generated fixture files independently of the generator's own code."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

SOURCE_FILES = {
    "departments": "ems/departments.csv",
    "employees": "ems/employees.csv",
    "documents": "dms/documents.jsonl",
    "document_versions": "dms/document_versions.jsonl",
    "records": "rms/records.jsonl",
    "document_activities": "wms/document_activities.jsonl",
}


def read_rows(path: Path) -> list[dict[str, Any]]:
    """Read a CSV (as strings) or JSON Lines file independently of the generator."""
    if path.suffix == ".csv":
        with path.open(encoding="utf-8", newline="") as file:
            return list(csv.DictReader(file))
    with path.open(encoding="utf-8") as file:
        return [json.loads(line) for line in file]


def read_variant(profile_dir: Path, variant: str) -> dict[str, list[dict[str, Any]]]:
    return {
        dataset: read_rows(profile_dir / variant / relative)
        for dataset, relative in SOURCE_FILES.items()
        if (profile_dir / variant / relative).is_file()
    }
