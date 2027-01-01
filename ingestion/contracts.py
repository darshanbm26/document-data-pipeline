"""Batch contracts: datasets, file names, fields and Parquet schemas.

These definitions are the extraction side of the source contracts in
architecture sections 3, 12 and 15. They are written out here instead of being
imported from ``data_generator``, because ingestion must not depend on the
test data generator (section 11): the generator only simulates the sources.
"""

from __future__ import annotations

from dataclasses import dataclass

import pyarrow as pa

from config.settings import DEFAULT_MYSQL_DATABASE, SMALL_PROFILE_MYSQL_DATABASE

SCHEMA_VERSION = 1

DEMO_MODE = "demo"
FULL_MODE = "full"

# Extraction profiles. The demo profile is the three-input first demo
# (section 9); small and scale are full six-input batches (section 3).
PROFILE_MODES = {"demo": DEMO_MODE, "small": FULL_MODE, "scale": FULL_MODE}
VARIANTS = ("clean", "faulty")
DEMO_VARIANTS = ("clean",)

# The one MySQL database each profile is extracted from. The binding is
# checked before connecting, so demo rows can never enter a small batch and
# small rows never enter a demo batch. Scale shares the default database
# with demo; the DMS loader lets that database hold only one profile at a time.
PROFILE_DATABASES = {
    "demo": DEFAULT_MYSQL_DATABASE,
    "small": SMALL_PROFILE_MYSQL_DATABASE,
    "scale": DEFAULT_MYSQL_DATABASE,
}

EMS = "EMS"
DMS = "DMS"
RMS = "RMS"
WMS = "WMS"

CSV = "csv"
PARQUET = "parquet"
JSONL = "jsonl"

UTC = "UTC"


@dataclass(frozen=True)
class DatasetSpec:
    """One source dataset as it appears inside a batch."""

    name: str
    source_system: str
    file_name: str
    file_format: str
    fields: tuple[str, ...]
    # Parquet datasets only: the exact Arrow schema written and verified.
    arrow_schema: pa.Schema | None = None
    # Primary identifier, used for ordering MySQL reads.
    key: str = ""


def _timestamp() -> pa.DataType:
    # DATETIME(6) holds UTC by project convention: microseconds, labelled UTC.
    return pa.timestamp("us", tz=UTC)


DOCUMENTS_SCHEMA = pa.schema(
    [
        pa.field("document_id", pa.string(), nullable=False),
        pa.field("document_name", pa.string(), nullable=False),
        pa.field("document_type", pa.string(), nullable=False),
        pa.field("department_id", pa.string(), nullable=False),
        pa.field("owner_id", pa.string(), nullable=True),
        pa.field("created_date", _timestamp(), nullable=False),
        pa.field("updated_date", _timestamp(), nullable=False),
        pa.field("expiry_date", pa.date32(), nullable=True),
        pa.field("document_status", pa.string(), nullable=False),
        pa.field("current_version", pa.int32(), nullable=False),
        pa.field("file_format", pa.string(), nullable=False),
        pa.field("file_size_kb", pa.int64(), nullable=False),
    ]
)

DOCUMENT_VERSIONS_SCHEMA = pa.schema(
    [
        pa.field("version_id", pa.string(), nullable=False),
        pa.field("document_id", pa.string(), nullable=False),
        pa.field("version_number", pa.int32(), nullable=False),
        pa.field("modified_by", pa.string(), nullable=False),
        pa.field("modified_date", _timestamp(), nullable=False),
        pa.field("file_size_kb", pa.int64(), nullable=False),
        pa.field("change_description", pa.string(), nullable=True),
    ]
)

DATASETS: dict[str, DatasetSpec] = {
    spec.name: spec
    for spec in (
        DatasetSpec(
            "departments",
            EMS,
            "departments.csv",
            CSV,
            (
                "department_id",
                "department_name",
                "business_unit",
                "department_head_id",
                "location",
                "department_status",
                "created_date",
                "last_updated",
            ),
            key="department_id",
        ),
        DatasetSpec(
            "employees",
            EMS,
            "employees.csv",
            CSV,
            (
                "employee_id",
                "employee_name",
                "department_id",
                "designation",
                "location",
                "joining_date",
                "employment_status",
                "exit_date",
                "last_updated",
            ),
            key="employee_id",
        ),
        DatasetSpec(
            "documents",
            DMS,
            "documents.parquet",
            PARQUET,
            tuple(DOCUMENTS_SCHEMA.names),
            DOCUMENTS_SCHEMA,
            key="document_id",
        ),
        DatasetSpec(
            "document_versions",
            DMS,
            "document_versions.parquet",
            PARQUET,
            tuple(DOCUMENT_VERSIONS_SCHEMA.names),
            DOCUMENT_VERSIONS_SCHEMA,
            key="version_id",
        ),
        DatasetSpec(
            "records",
            RMS,
            "records.jsonl",
            JSONL,
            (
                "record_id",
                "document_id",
                "retention_years",
                "classification",
                "archive_status",
                "legal_hold",
                "retention_start_date",
                "retention_end_date",
                "last_updated",
            ),
            key="record_id",
        ),
        DatasetSpec(
            "document_activities",
            WMS,
            "document_activities.jsonl",
            JSONL,
            (
                "activity_id",
                "document_id",
                "workflow_id",
                "version_number",
                "activity_type",
                "performed_by",
                "activity_timestamp",
                "details",
            ),
            key="activity_id",
        ),
    )
}

# Datasets per mode, in dependency order (section 15). The demo needs no
# versions, RMS or WMS (section 9).
MODE_DATASETS: dict[str, tuple[str, ...]] = {
    DEMO_MODE: ("departments", "employees", "documents"),
    FULL_MODE: tuple(DATASETS),
}

MANIFEST_FILE = "manifest.json"

# Where the file-delivered sources (EMS and WMS) are dropped, relative to
# <source-dir>/<profile>/<variant>/. DMS and RMS are read from their live
# services only, never from files.
SOURCE_DROP_PATHS = {
    "departments": "ems/departments.csv",
    "employees": "ems/employees.csv",
    "document_activities": "wms/document_activities.jsonl",
}


def mode_for_profile(profile: str) -> str:
    try:
        return PROFILE_MODES[profile]
    except KeyError:
        choices = ", ".join(PROFILE_MODES)
        raise ValueError(
            f"Unknown profile {profile!r}; choose one of: {choices}"
        ) from None
