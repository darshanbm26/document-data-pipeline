"""Batch preflight, raw readers and replay decisions for the Bronze layer (T6).

This is a plain Python module (not a notebook) that sits beside the Databricks
notebook sources ``00_preflight.py`` and ``01_bronze.py``. It has no Spark
import, so the same checks and decisions run in local pytest and in Databricks;
the Spark side lives in ``bronze_spark.py``.

Why the contracts are restated here instead of imported from ``ingestion``:
``ingestion.contracts`` imports ``config.settings``, which needs python-dotenv
and describes local MySQL settings. Neither belongs in a Databricks cluster.
The consumer side therefore keeps its own copy of the batch contract, and a
local test asserts that it matches the producer side exactly (sections 3, 15).

Source row positions (section 17) are assigned here, by a single sequential
reader, before any data reaches Spark:

- CSV: the 1-based ordinal of the data record returned by Python's csv parser
  (header excluded). A quoted field spanning several lines is one record.
- JSON Lines: the 1-based physical line number; each line is one record.
- Parquet: the 1-based row ordinal reading row groups in file order.

The file bytes are fixed by the manifest checksum, so the same file always
yields the same positions, and identical repeated events keep distinct ones.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path, PurePosixPath
from typing import Any, Protocol

import pyarrow as pa
import pyarrow.parquet as pq

# ---------------------------------------------------------------------------
# Batch contract (must match ingestion/contracts.py and ingestion/batch.py)
# ---------------------------------------------------------------------------

SCHEMA_VERSION = 1
MANIFEST_FILE = "manifest.json"
BATCHES_FOLDER = "batches"
DEMO_MODE = "demo"
FULL_MODE = "full"
PROFILE_MODES = {"demo": DEMO_MODE, "small": FULL_MODE, "scale": FULL_MODE}
VARIANTS = ("clean", "faulty")
DEMO_VARIANTS = ("clean",)
TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

BATCH_ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
RUN_ID_PATTERN = re.compile(r"[0-9a-f]{32}")
SHA256_PATTERN = re.compile(r"[0-9a-f]{64}")
# Unity Catalog names used here are restricted to a safe subset, so they can be
# quoted with backticks and never change the meaning of a SQL statement.
IDENTIFIER_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")

MANIFEST_KEYS = frozenset(
    {
        "schema_version",
        "batch_id",
        "run_id",
        "profile",
        "mode",
        "variant",
        "as_of_utc",
        "files",
    }
)
FILE_KEYS = frozenset(
    {"dataset", "file", "source_system", "bytes", "row_count", "sha256"}
)

# Hashing and reading work in bounded blocks; the manifest itself is tiny.
BLOCK_SIZE = 1 << 20
MAX_MANIFEST_BYTES = 1 << 20
DEFAULT_CHUNK_SIZE = 5000
MAX_CHUNK_SIZE = 100_000

CSV = "csv"
PARQUET = "parquet"
JSONL = "jsonl"


def _utc_timestamp() -> pa.DataType:
    return pa.timestamp("us", tz="UTC")


DOCUMENTS_SCHEMA = pa.schema(
    [
        pa.field("document_id", pa.string(), nullable=False),
        pa.field("document_name", pa.string(), nullable=False),
        pa.field("document_type", pa.string(), nullable=False),
        pa.field("department_id", pa.string(), nullable=False),
        pa.field("owner_id", pa.string(), nullable=True),
        pa.field("created_date", _utc_timestamp(), nullable=False),
        pa.field("updated_date", _utc_timestamp(), nullable=False),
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
        pa.field("modified_date", _utc_timestamp(), nullable=False),
        pa.field("file_size_kb", pa.int64(), nullable=False),
        pa.field("change_description", pa.string(), nullable=True),
    ]
)


@dataclass(frozen=True)
class DatasetContract:
    """One dataset as it arrives in a batch and as it is stored in Bronze."""

    name: str
    source_system: str
    file_name: str
    file_format: str
    fields: tuple[str, ...]
    arrow_schema: pa.Schema | None = None


DATASETS: dict[str, DatasetContract] = {
    spec.name: spec
    for spec in (
        DatasetContract(
            "departments",
            "EMS",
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
        ),
        DatasetContract(
            "employees",
            "EMS",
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
        ),
        DatasetContract(
            "documents",
            "DMS",
            "documents.parquet",
            PARQUET,
            tuple(DOCUMENTS_SCHEMA.names),
            DOCUMENTS_SCHEMA,
        ),
        DatasetContract(
            "document_versions",
            "DMS",
            "document_versions.parquet",
            PARQUET,
            tuple(DOCUMENT_VERSIONS_SCHEMA.names),
            DOCUMENT_VERSIONS_SCHEMA,
        ),
        DatasetContract(
            "records",
            "RMS",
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
        ),
        DatasetContract(
            "document_activities",
            "WMS",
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
        ),
    )
}

# Load order follows section 15: reference data first.
MODE_DATASETS: dict[str, tuple[str, ...]] = {
    DEMO_MODE: ("departments", "employees", "documents"),
    FULL_MODE: tuple(DATASETS),
}

# ---------------------------------------------------------------------------
# Bronze table layout
# ---------------------------------------------------------------------------

RAW_PAYLOAD_COLUMN = "_raw_payload"
BATCH_ID_COLUMN = "_batch_id"
SOURCE_SYSTEM_COLUMN = "_source_system"
SOURCE_FILE_COLUMN = "_source_file"
POSITION_COLUMN = "_source_row_position"
INGESTION_TIMESTAMP_COLUMN = "_ingestion_timestamp"
METADATA_COLUMNS: tuple[tuple[str, str], ...] = (
    (BATCH_ID_COLUMN, "string"),
    (SOURCE_SYSTEM_COLUMN, "string"),
    (SOURCE_FILE_COLUMN, "string"),
    (POSITION_COLUMN, "bigint"),
    (INGESTION_TIMESTAMP_COLUMN, "timestamp"),
)
# The recovery write key (section 17). It identifies a row of one delivered
# file, never a business entity, so no cross-delivery deduplication happens.
WRITE_KEY = (BATCH_ID_COLUMN, SOURCE_FILE_COLUMN, POSITION_COLUMN)

# Spark SQL type names (DataType.simpleString()) for the Parquet types used.
_ARROW_TO_SPARK = {
    pa.string(): "string",
    _utc_timestamp(): "timestamp",
    pa.date32(): "date",
    pa.int32(): "int",
    pa.int64(): "bigint",
}

DELIVERY_TABLE = "bronze_deliveries"
DELIVERY_COLUMNS: tuple[tuple[str, str], ...] = (
    ("batch_id", "string"),
    ("dataset", "string"),
    ("source_system", "string"),
    ("source_file", "string"),
    ("extraction_run_id", "string"),
    ("profile", "string"),
    ("mode", "string"),
    ("variant", "string"),
    ("as_of_utc", "string"),
    ("file_bytes", "bigint"),
    ("file_sha256", "string"),
    ("manifest_row_count", "bigint"),
    ("status", "string"),
    ("loaded_row_count", "bigint"),
    ("bronze_attempt_id", "string"),
    ("event_utc", "timestamp"),
)
# Fields that identify a delivery. A saved delivery that differs in any of them
# from the incoming manifest means the content under the batch ID changed.
FINGERPRINT_FIELDS = (
    "batch_id",
    "dataset",
    "source_system",
    "source_file",
    "extraction_run_id",
    "profile",
    "mode",
    "variant",
    "as_of_utc",
    "file_bytes",
    "file_sha256",
    "manifest_row_count",
)
STARTED = "STARTED"
COMPLETED = "COMPLETED"


def bronze_columns(dataset: str) -> list[tuple[str, str]]:
    """Column names and Spark SQL types of one Bronze table, in order.

    - CSV fields stay strings: no type inference, so leading zeroes, invalid
      dates and unknown categories arrive exactly as written.
    - Parquet fields keep their exported types (microsecond UTC timestamps,
      dates, INT, BIGINT), because the DMS export already typed them.
    - JSON Lines fields are stored as text and the whole original line is kept
      in ``_raw_payload``, so nested details, unexpected keys and JSON types are
      never lost before Silver parses them.
    """
    spec = DATASETS[dataset]
    if spec.file_format == PARQUET:
        assert spec.arrow_schema is not None
        columns = [(f.name, _ARROW_TO_SPARK[f.type]) for f in spec.arrow_schema]
    else:
        columns = [(name, "string") for name in spec.fields]
        if spec.file_format == JSONL:
            columns.append((RAW_PAYLOAD_COLUMN, "string"))
    return columns + list(METADATA_COLUMNS)


# ---------------------------------------------------------------------------
# Parameters
# ---------------------------------------------------------------------------

REQUIRED_SCHEMA_ROLES = ("bronze", "audit")
PARAMETER_NAMES = (
    "catalog",
    "schema_mapping",
    "volume_root",
    "profile",
    "batch_id",
    "reporting_date",
    "table_prefix",
    "chunk_size",
)


class BronzeError(Exception):
    """Base class for Bronze errors that must stop the notebook."""


class SourceFormatError(BronzeError):
    """A batch file cannot be read as its contract requires."""


@dataclass(frozen=True)
class BronzeParameters:
    catalog: str
    schemas: dict[str, str]
    volume_root: str
    profile: str
    batch_id: str
    reporting_date: date
    table_prefix: str = ""
    chunk_size: int = DEFAULT_CHUNK_SIZE

    @property
    def mode(self) -> str:
        return PROFILE_MODES[self.profile]

    @property
    def datasets(self) -> tuple[str, ...]:
        return MODE_DATASETS[self.mode]

    @property
    def batch_dir(self) -> Path:
        return Path(self.volume_root, BATCHES_FOLDER, self.batch_id)

    def table_name(self, dataset: str) -> str:
        """Backtick-quoted three-part name of a dataset's Bronze table."""
        return quote_name(
            self.catalog, self.schemas["bronze"], self.table_prefix + dataset
        )

    @property
    def delivery_table(self) -> str:
        return quote_name(
            self.catalog, self.schemas["audit"], self.table_prefix + DELIVERY_TABLE
        )


def quote_name(*parts: str) -> str:
    for part in parts:
        if not IDENTIFIER_PATTERN.fullmatch(part):
            raise ValueError(f"unsafe identifier: {part!r}")
    return ".".join(f"`{part}`" for part in parts)


def validate_volume_root(value: str) -> list[str]:
    """A Unity Catalog volume path such as /Volumes/<catalog>/<schema>/<volume>."""
    if not value:
        return ["volume_root is required"]
    if "\\" in value or "\x00" in value or ":" in value:
        return ["volume_root must be a plain /Volumes path (no dbfs: or drive)"]
    path = PurePosixPath(value)
    parts = path.parts
    if (
        not path.is_absolute()
        or len(parts) < 5
        or parts[1] != "Volumes"
        or "//" in value
    ):
        return ["volume_root must look like /Volumes/<catalog>/<schema>/<volume>"]
    if any(part in {".", ".."} for part in value.split("/")):
        return ["volume_root must not contain . or .. segments"]
    if not all(IDENTIFIER_PATTERN.fullmatch(part) for part in parts[2:5]):
        return ["volume_root catalog, schema and volume names must be identifiers"]
    return []


def parse_parameters(
    raw: Mapping[str, str],
) -> tuple[BronzeParameters | None, list[str]]:
    """Validate notebook parameters. Returns (parameters, errors)."""
    errors: list[str] = []
    value = {name: str(raw.get(name, "") or "").strip() for name in PARAMETER_NAMES}

    catalog = value["catalog"]
    if not IDENTIFIER_PATTERN.fullmatch(catalog):
        errors.append("catalog is required and must be a simple identifier")

    schemas: dict[str, str] = {}
    try:
        mapping = json.loads(value["schema_mapping"])
    except ValueError:
        mapping = None
    if not isinstance(mapping, dict):
        errors.append(
            'schema_mapping must be a JSON object like {"bronze": "bronze", '
            '"audit": "audit"}'
        )
    else:
        for role in REQUIRED_SCHEMA_ROLES:
            name = mapping.get(role)
            if not isinstance(name, str) or not IDENTIFIER_PATTERN.fullmatch(name):
                errors.append(f"schema_mapping.{role} must be a simple identifier")
            else:
                schemas[role] = name
        # Other layers' roles (silver, gold) may be present for later notebooks;
        # they are checked only for safety here.
        for role, name in mapping.items():
            if role not in REQUIRED_SCHEMA_ROLES and not (
                isinstance(name, str) and IDENTIFIER_PATTERN.fullmatch(name)
            ):
                errors.append(f"schema_mapping.{role} must be a simple identifier")

    errors.extend(validate_volume_root(value["volume_root"]))

    profile = value["profile"]
    if profile not in PROFILE_MODES:
        errors.append(f"profile must be one of {', '.join(PROFILE_MODES)}")

    batch_id = value["batch_id"]
    if not BATCH_ID_PATTERN.fullmatch(batch_id):
        errors.append(
            "batch_id must be 1-64 letters, digits, '-' or '_' starting with a "
            "letter or digit"
        )

    reporting_date: date | None = None
    try:
        reporting_date = date.fromisoformat(value["reporting_date"])
        if len(value["reporting_date"]) != 10:
            raise ValueError
    except ValueError:
        errors.append("reporting_date must be a date like 2026-12-30")

    prefix = value["table_prefix"]
    if prefix and not IDENTIFIER_PATTERN.fullmatch(prefix):
        errors.append("table_prefix must be empty or a simple identifier")

    chunk_size = DEFAULT_CHUNK_SIZE
    if value["chunk_size"]:
        try:
            chunk_size = int(value["chunk_size"])
        except ValueError:
            chunk_size = 0
        if not 1 <= chunk_size <= MAX_CHUNK_SIZE:
            errors.append(f"chunk_size must be an integer from 1 to {MAX_CHUNK_SIZE}")

    if errors:
        return None, errors
    assert reporting_date is not None
    return (
        BronzeParameters(
            catalog=catalog,
            schemas=schemas,
            volume_root=value["volume_root"].rstrip("/"),
            profile=profile,
            batch_id=batch_id,
            reporting_date=reporting_date,
            table_prefix=prefix,
            chunk_size=chunk_size,
        ),
        [],
    )


# ---------------------------------------------------------------------------
# Check results
# ---------------------------------------------------------------------------

PASS = "PASS"
FAIL = "FAIL"
SKIPPED = "SKIPPED"


@dataclass(frozen=True)
class Check:
    name: str
    status: str
    detail: str = ""
    dataset: str = "-"

    def as_row(self) -> dict[str, str]:
        return {
            "check": self.name,
            "dataset": self.dataset,
            "status": self.status,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class VerifiedFile:
    dataset: str
    path: Path
    entry: dict[str, Any]
    counted: int


@dataclass
class PreflightReport:
    checks: list[Check] = field(default_factory=list)
    manifest: dict[str, Any] | None = None
    files: dict[str, VerifiedFile] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return bool(self.checks) and all(c.status != FAIL for c in self.checks)

    def add(self, name: str, status: str, detail: str = "", dataset: str = "-") -> bool:
        self.checks.append(Check(name, status, detail, dataset))
        return status == PASS

    def failures(self) -> list[Check]:
        return [c for c in self.checks if c.status == FAIL]

    def rows(self) -> list[dict[str, str]]:
        return [c.as_row() for c in self.checks]


# ---------------------------------------------------------------------------
# Reading files (bounded memory) and assigning positions
# ---------------------------------------------------------------------------


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        while block := file.read(BLOCK_SIZE):
            digest.update(block)
    return digest.hexdigest()


def _iter_csv(path: Path, spec: DatasetContract) -> Iterator[tuple[int, tuple]]:
    with path.open(encoding="utf-8", newline="") as file:
        reader = csv.reader(file, strict=True)
        header = next(reader, None)
        if header is None:
            raise SourceFormatError("missing header row")
        if tuple(header) != spec.fields:
            raise SourceFormatError(
                "header does not match the contract columns "
                "(check order, spelling and a UTF-8 byte order mark)"
            )
        width = len(spec.fields)
        for position, row in enumerate(reader, start=1):
            # A malformed row stops the batch instead of being dropped or padded.
            if not row:
                raise SourceFormatError(f"record {position} is a blank line")
            if len(row) != width:
                raise SourceFormatError(
                    f"record {position} has {len(row)} fields, expected {width}"
                )
            yield position, tuple(row)


def json_text(value: Any) -> str | None:
    """Text form of one top-level JSON value for a Bronze string column."""
    if value is None:
        return None
    if isinstance(value, str):
        return value
    # Numbers, booleans and nested objects keep their JSON spelling.
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _iter_jsonl(path: Path, spec: DatasetContract) -> Iterator[tuple[int, tuple]]:
    with path.open("rb") as file:
        for position, raw in enumerate(file, start=1):
            try:
                line = raw.decode("utf-8")
                value = json.loads(line)
            except (UnicodeDecodeError, ValueError):
                raise SourceFormatError(
                    f"line {position} is not valid UTF-8 JSON"
                ) from None
            if not isinstance(value, dict):
                raise SourceFormatError(f"line {position} is not a JSON object")
            payload = line[:-1] if line.endswith("\n") else line
            yield (
                position,
                tuple(json_text(value.get(name)) for name in spec.fields) + (payload,),
            )


def _open_parquet(path: Path, spec: DatasetContract) -> pq.ParquetFile:
    parquet = pq.ParquetFile(path)
    assert spec.arrow_schema is not None
    if not parquet.schema_arrow.equals(spec.arrow_schema, check_metadata=False):
        raise SourceFormatError("Parquet schema differs from the contract")
    return parquet


def _iter_parquet(
    path: Path, spec: DatasetContract, batch_size: int
) -> Iterator[tuple[int, tuple]]:
    parquet = _open_parquet(path, spec)
    position = 0
    # iter_batches reads row groups sequentially in file order, so the ordinal
    # is deterministic for identical bytes.
    for batch in parquet.iter_batches(batch_size=batch_size, use_threads=False):
        columns = [batch.column(name).to_pylist() for name in spec.fields]
        for values in zip(*columns, strict=True):
            position += 1
            yield position, values


def iter_source_rows(
    path: Path, dataset: str, batch_size: int = DEFAULT_CHUNK_SIZE
) -> Iterator[tuple[int, tuple]]:
    """Yield (position, source values) in file order, one record at a time."""
    spec = DATASETS[dataset]
    if spec.file_format == CSV:
        return _iter_csv(path, spec)
    if spec.file_format == JSONL:
        return _iter_jsonl(path, spec)
    return _iter_parquet(path, spec, batch_size)


def count_source_rows(path: Path, dataset: str) -> int:
    """Independent record count; parses every record so a load cannot fail later.

    Parquet is counted from the file metadata after its schema is checked,
    because the column types are already enforced by the format.
    """
    spec = DATASETS[dataset]
    try:
        if spec.file_format == PARQUET:
            return _open_parquet(path, spec).metadata.num_rows
        return sum(1 for _ in iter_source_rows(path, dataset))
    except (UnicodeDecodeError, csv.Error) as error:
        raise SourceFormatError(f"cannot be parsed: {type(error).__name__}") from None
    except pa.ArrowException:
        raise SourceFormatError("not a readable Parquet file") from None


def bronze_rows(
    path: Path,
    dataset: str,
    batch_id: str,
    ingestion_timestamp: datetime,
    batch_size: int = DEFAULT_CHUNK_SIZE,
) -> Iterator[tuple]:
    """Full Bronze rows: source values, then the metadata columns in order."""
    spec = DATASETS[dataset]
    for position, values in iter_source_rows(path, dataset, batch_size):
        yield values + (
            batch_id,
            spec.source_system,
            spec.file_name,
            position,
            ingestion_timestamp,
        )


def chunked(rows: Iterable[tuple], size: int) -> Iterator[list[tuple]]:
    chunk: list[tuple] = []
    for row in rows:
        chunk.append(row)
        if len(chunk) == size:
            yield chunk
            chunk = []
    if chunk:
        yield chunk


# ---------------------------------------------------------------------------
# File preflight (no Spark)
# ---------------------------------------------------------------------------


def _is_count(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _unsafe_relative_name(name: str) -> bool:
    return (
        not name
        or "/" in name
        or "\\" in name
        or "\x00" in name
        or name in {".", ".."}
        or name.startswith("~")
    )


def _read_manifest(report: PreflightReport, batch_dir: Path) -> dict | None:
    path = batch_dir / MANIFEST_FILE
    if path.is_symlink() or not path.is_file():
        report.add(
            "manifest.present",
            FAIL,
            "manifest.json not found: upload it last, after every data file",
        )
        return None
    if path.stat().st_size > MAX_MANIFEST_BYTES:
        report.add("manifest.present", FAIL, "manifest.json is larger than 1 MiB")
        return None
    report.add("manifest.present", PASS, MANIFEST_FILE)
    try:
        manifest = json.loads(path.read_bytes().decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        report.add("manifest.json", FAIL, "manifest.json is not valid UTF-8 JSON")
        return None
    if not isinstance(manifest, dict):
        report.add("manifest.json", FAIL, "manifest.json must hold a JSON object")
        return None
    report.add("manifest.json", PASS)
    return manifest


def _check_identity(
    report: PreflightReport, manifest: dict, params: BronzeParameters
) -> bool:
    problems: list[str] = []
    keys = set(manifest)
    if missing := sorted(MANIFEST_KEYS - keys):
        problems.append(f"missing keys: {', '.join(missing)}")
    if unexpected := sorted(keys - MANIFEST_KEYS):
        problems.append(f"unexpected keys: {', '.join(unexpected)}")
    if problems:
        report.add("manifest.keys", FAIL, "; ".join(problems))
        return False
    report.add("manifest.keys", PASS)

    if manifest["schema_version"] != SCHEMA_VERSION:
        report.add(
            "manifest.schema_version",
            FAIL,
            f"unsupported schema_version {manifest['schema_version']!r}; "
            f"expected {SCHEMA_VERSION}",
        )
        return False
    report.add("manifest.schema_version", PASS, str(SCHEMA_VERSION))

    if manifest["batch_id"] != params.batch_id:
        problems.append("batch_id does not match the batch_id parameter and folder")
    if manifest["profile"] != params.profile:
        problems.append("profile does not match the profile parameter")
    elif manifest["mode"] != params.mode:
        problems.append(f"mode must be {params.mode!r} for profile {params.profile}")
    run_id = manifest["run_id"]
    if not isinstance(run_id, str) or not RUN_ID_PATTERN.fullmatch(run_id):
        problems.append("run_id must be 32 lowercase hexadecimal characters")
    allowed = DEMO_VARIANTS if params.mode == DEMO_MODE else VARIANTS
    if manifest["variant"] not in allowed:
        problems.append(f"variant must be one of {', '.join(allowed)}")
    try:
        datetime.strptime(manifest["as_of_utc"], TIMESTAMP_FORMAT)
    except (TypeError, ValueError):
        problems.append("as_of_utc must look like 2027-01-01T10:15:00Z")
    if problems:
        report.add("manifest.identity", FAIL, "; ".join(problems))
        return False
    report.add(
        "manifest.identity",
        PASS,
        f"batch {params.batch_id}, profile {params.profile}, mode {params.mode}",
    )
    return True


def _check_datasets(
    report: PreflightReport, files: list, params: BronzeParameters
) -> dict[str, dict]:
    """Return the well-formed entries of required datasets, keyed by dataset."""
    problems: list[str] = []
    listed = [e.get("dataset") for e in files if isinstance(e, dict)]
    if len(listed) != len(files):
        problems.append("every files entry must be a JSON object")
    duplicates = sorted({d for d in listed if listed.count(d) > 1}, key=str)
    for dataset in duplicates:
        problems.append(f"{dataset} listed more than once")
    for dataset in listed:
        if dataset not in DATASETS:
            problems.append(f"unknown dataset {dataset!r}")
    for dataset in params.datasets:
        if dataset not in listed:
            problems.append(f"{dataset} is required in {params.mode} mode")
    for dataset in sorted({d for d in listed if d in DATASETS} - set(params.datasets)):
        problems.append(f"{dataset} is not expected in {params.mode} mode")
    if problems:
        report.add("manifest.datasets", FAIL, "; ".join(problems))
    else:
        report.add(
            "manifest.datasets",
            PASS,
            f"{len(params.datasets)} datasets for {params.mode} mode",
        )
    return {
        e["dataset"]: e
        for e in files
        if isinstance(e, dict)
        and e.get("dataset") in params.datasets
        and e.get("dataset") not in duplicates
    }


def _check_entry(
    report: PreflightReport, dataset: str, entry: dict, batch_dir: Path
) -> VerifiedFile | None:
    spec = DATASETS[dataset]

    def fail(name: str, detail: str) -> None:
        report.add(name, FAIL, detail, dataset)

    if set(entry) != FILE_KEYS:
        fail("file.entry", f"entry must have exactly: {', '.join(sorted(FILE_KEYS))}")
        return None
    name = entry["file"]
    if not isinstance(name, str) or _unsafe_relative_name(name):
        # Checked before anything touches the file system: "../x", "/etc/x"
        # and "a/b" can never reach outside the batch folder.
        fail("file.path", f"unsafe relative file name {name!r}")
        return None
    if name != spec.file_name:
        fail("file.path", f"file must be {spec.file_name}, manifest says {name}")
        return None
    report.add("file.path", PASS, name, dataset)
    size, rows, digest = entry["bytes"], entry["row_count"], entry["sha256"]
    if entry["source_system"] != spec.source_system:
        fail("file.entry", f"source_system must be {spec.source_system}")
        return None
    if not _is_count(size) or not _is_count(rows):
        fail("file.entry", "bytes and row_count must be integers >= 0")
        return None
    if not isinstance(digest, str) or not SHA256_PATTERN.fullmatch(digest):
        fail("file.entry", "sha256 must be 64 lowercase hexadecimal characters")
        return None
    report.add("file.entry", PASS, f"{spec.source_system}, {spec.file_format}", dataset)

    path = batch_dir / name
    if path.is_symlink() or not path.is_file():
        fail("file.exists", f"{name} is missing or not a regular file")
        return None
    report.add("file.exists", PASS, name, dataset)
    actual_size = path.stat().st_size
    if actual_size != size:
        fail("file.bytes", f"{actual_size} bytes, manifest says {size}")
        return None
    report.add("file.bytes", PASS, f"{size} bytes", dataset)
    # The checksum covers the original bytes and is verified before parsing.
    if file_sha256(path) != digest:
        fail("file.sha256", "SHA-256 of the original bytes does not match")
        return None
    report.add("file.sha256", PASS, digest[:12] + "...", dataset)
    try:
        counted = count_source_rows(path, dataset)
    except SourceFormatError as error:
        fail("file.parse", str(error))
        return None
    report.add("file.parse", PASS, f"{spec.file_format} parsed", dataset)
    if counted != rows:
        fail("file.count", f"counted {counted} records, manifest says {rows}")
        return None
    report.add("file.count", PASS, f"{counted} records", dataset)
    return VerifiedFile(dataset, path, entry, counted)


def _skip_datasets(report: PreflightReport, datasets: Iterable[str], why: str) -> None:
    for dataset in datasets:
        report.add("file.checks", SKIPPED, why, dataset)


def preflight_batch(
    params: BronzeParameters, report: PreflightReport | None = None
) -> PreflightReport:
    """Verify the uploaded batch folder: manifest, names, sizes, hashes, counts.

    Every required dataset gets its own checks; datasets outside the mode are
    reported as SKIPPED. Any FAIL means the batch must not be loaded.
    """
    report = report if report is not None else PreflightReport()
    batch_dir = params.batch_dir
    not_in_mode = [d for d in DATASETS if d not in params.datasets]

    def stop(why: str) -> PreflightReport:
        _skip_datasets(report, params.datasets, why)
        _skip_datasets(report, not_in_mode, f"not part of {params.mode} mode")
        return report

    if batch_dir.is_symlink() or not batch_dir.is_dir():
        report.add(
            "batch.directory",
            FAIL,
            f"{batch_dir} not found: upload the batch folder under "
            f"{BATCHES_FOLDER}/<batch_id>/",
        )
        return stop("batch folder missing")
    report.add("batch.directory", PASS, str(batch_dir))

    manifest = _read_manifest(report, batch_dir)
    if manifest is None:
        return stop("manifest unusable")
    report.manifest = manifest
    if not _check_identity(report, manifest, params):
        return stop("manifest identity failed")
    files = manifest["files"]
    if not isinstance(files, list):
        report.add("manifest.datasets", FAIL, "files must be a list")
        return stop("manifest files unusable")
    entries = _check_datasets(report, files, params)

    expected_names = {MANIFEST_FILE} | {
        e.get("file") for e in files if isinstance(e, dict)
    }
    unexpected = sorted(
        p.name for p in batch_dir.iterdir() if p.name not in expected_names
    )
    if unexpected:
        report.add(
            "batch.unexpected_entries",
            FAIL,
            "not in manifest: " + ", ".join(unexpected),
        )
    else:
        report.add("batch.unexpected_entries", PASS, "only manifest files present")

    for dataset in params.datasets:
        entry = entries.get(dataset)
        if entry is None:
            report.add("file.checks", SKIPPED, "no usable manifest entry", dataset)
            continue
        verified = _check_entry(report, dataset, entry, batch_dir)
        if verified is not None:
            report.files[dataset] = verified
    _skip_datasets(report, not_in_mode, f"not part of {params.mode} mode")
    return report


# ---------------------------------------------------------------------------
# Delivery metadata and replay decisions
# ---------------------------------------------------------------------------

LOAD = "LOAD"
RECOVER = "RECOVER"
SKIP = "SKIP"
REJECT = "REJECT"
INCONSISTENT = "INCONSISTENT"

REPLAY_STATUS = {
    LOAD: "FIRST_LOAD",
    RECOVER: "RECOVERED",
    SKIP: "REPLAY_SKIPPED",
    REJECT: "REJECTED_CHANGED",
    INCONSISTENT: "INCONSISTENT",
}


def delivery_fingerprint(manifest: Mapping[str, Any], entry: Mapping[str, Any]):
    """The delivery identity of one manifest file entry."""
    return {
        "batch_id": manifest["batch_id"],
        "dataset": entry["dataset"],
        "source_system": entry["source_system"],
        "source_file": entry["file"],
        "extraction_run_id": manifest["run_id"],
        "profile": manifest["profile"],
        "mode": manifest["mode"],
        "variant": manifest["variant"],
        "as_of_utc": manifest["as_of_utc"],
        "file_bytes": entry["bytes"],
        "file_sha256": entry["sha256"],
        "manifest_row_count": entry["row_count"],
    }


def delivery_event(
    manifest: Mapping[str, Any],
    entry: Mapping[str, Any],
    status: str,
    attempt_id: str,
    event_utc: datetime,
    loaded_row_count: int | None = None,
) -> dict[str, Any]:
    event = delivery_fingerprint(manifest, entry)
    event.update(
        status=status,
        loaded_row_count=loaded_row_count,
        bronze_attempt_id=attempt_id,
        event_utc=event_utc,
    )
    return event


def changed_deliveries(
    manifest: Mapping[str, Any], saved: Sequence[Mapping[str, Any]]
) -> dict[str, list[str]]:
    """Datasets whose saved delivery differs from the incoming manifest.

    Saved events of this batch for datasets that the incoming manifest no
    longer lists are reported under that dataset too: the batch changed.
    """
    incoming = {
        e["dataset"]: delivery_fingerprint(manifest, e) for e in manifest["files"]
    }
    changes: dict[str, list[str]] = {}
    for event in saved:
        dataset = event["dataset"]
        expected = incoming.get(dataset)
        if expected is None:
            changes.setdefault(dataset, []).append(
                "delivered before but missing from the incoming manifest"
            )
            continue
        differing = changes.setdefault(dataset, [])
        for name in FINGERPRINT_FIELDS:
            if event.get(name) != expected[name] and name not in differing:
                differing.append(name)
    return {dataset: names for dataset, names in changes.items() if names}


@dataclass(frozen=True)
class RowStats:
    """Rows of one batch and file in a Bronze table (never the whole table)."""

    count: int = 0
    distinct_positions: int = 0
    min_position: int | None = None
    max_position: int | None = None


def batch_row_problems(stats: RowStats, expected: int) -> list[str]:
    problems = []
    if stats.count != expected:
        problems.append(f"{stats.count} rows for this batch, manifest says {expected}")
    if stats.distinct_positions != stats.count:
        problems.append("duplicate source row positions for this batch")
    if expected and (stats.min_position, stats.max_position) != (1, expected):
        problems.append(f"positions must run from 1 to {expected}")
    return problems


@dataclass(frozen=True)
class DatasetPlan:
    dataset: str
    action: str
    reason: str
    expected: int
    before: RowStats


def decide_replay(
    dataset: str,
    expected: int,
    saved: Sequence[Mapping[str, Any]],
    changes: Sequence[str],
    before: RowStats,
) -> DatasetPlan:
    """Choose what to do with one verified file of the incoming batch.

    - changed saved delivery -> REJECT (changed content under the batch ID)
    - COMPLETED and persisted rows match -> SKIP (identical replay)
    - COMPLETED but persisted rows differ -> INCONSISTENT (investigate)
    - STARTED only, or rows without any saved event -> RECOVER
    - nothing saved and no rows -> LOAD
    """

    def plan(action: str, reason: str) -> DatasetPlan:
        return DatasetPlan(dataset, action, reason, expected, before)

    if changes:
        return plan(REJECT, "saved delivery differs: " + ", ".join(changes))
    statuses = {event.get("status") for event in saved}
    if COMPLETED in statuses:
        problems = batch_row_problems(before, expected)
        if problems:
            return plan(INCONSISTENT, "completed earlier but " + "; ".join(problems))
        return plan(SKIP, "identical delivery already completed")
    if STARTED in statuses:
        return plan(RECOVER, "earlier attempt did not complete")
    if before.count:
        return plan(RECOVER, "rows exist without a delivery record")
    return plan(LOAD, "first delivery of this batch")


# ---------------------------------------------------------------------------
# Load orchestration (storage supplied by the caller)
# ---------------------------------------------------------------------------


class BronzeStore(Protocol):
    """What the loader needs from storage. Spark implements it in Databricks."""

    def table_problems(self, dataset: str | None) -> list[str]:
        """Compatibility problems of an existing table (None = delivery table)."""

    def saved_deliveries(self, batch_id: str) -> list[dict[str, Any]]: ...

    def row_stats(self, dataset: str, batch_id: str, source_file: str) -> RowStats: ...

    def ensure_tables(self, datasets: Sequence[str]) -> None: ...

    def insert_rows(self, dataset: str, rows: list[tuple], skip_existing: bool):
        """Append rows; with skip_existing, rows whose write key exists are dropped."""

    def record_delivery(self, event: dict[str, Any]) -> None: ...


class BronzeLoadError(BronzeError):
    def __init__(self, message: str, summary: list[dict[str, Any]]) -> None:
        super().__init__(message)
        self.summary = summary


SUMMARY_COLUMNS = (
    "batch_id",
    "dataset",
    "source_system",
    "expected_manifest_count",
    "actual_source_count",
    "existing_batch_rows",
    "newly_inserted_rows",
    "final_batch_row_count",
    "validation_status",
    "replay_status",
)


def summary_row(
    batch_id: str,
    dataset: str,
    expected: int | None = None,
    actual: int | None = None,
    before: int | None = None,
    after: int | None = None,
    validation: str = SKIPPED,
    replay: str = "NOT_IN_MODE",
) -> dict[str, Any]:
    inserted = None if before is None or after is None else after - before
    return dict(
        zip(
            SUMMARY_COLUMNS,
            (
                batch_id,
                dataset,
                DATASETS[dataset].source_system,
                expected,
                actual,
                before,
                inserted,
                after,
                validation,
                replay,
            ),
            strict=True,
        )
    )


def plan_batch(
    store: BronzeStore, report: PreflightReport, params: BronzeParameters
) -> list[DatasetPlan]:
    """Validate tables and saved deliveries, then decide per dataset. No writes."""
    if not report.ok or report.manifest is None:
        raise BronzeLoadError("preflight failed: the batch will not be loaded", [])
    problems = [
        f"{name or DELIVERY_TABLE}: {problem}"
        for name in (*params.datasets, None)
        for problem in store.table_problems(name)
    ]
    if problems:
        raise BronzeLoadError("incompatible tables: " + "; ".join(problems), [])

    saved = store.saved_deliveries(params.batch_id)
    changes = changed_deliveries(report.manifest, saved)
    plans = []
    for dataset in params.datasets:
        verified = report.files[dataset]
        plans.append(
            decide_replay(
                dataset,
                verified.entry["row_count"],
                [e for e in saved if e["dataset"] == dataset],
                changes.get(dataset, []),
                store.row_stats(dataset, params.batch_id, verified.entry["file"]),
            )
        )
    # A dataset saved for this batch that is no longer required is a change too.
    for dataset in sorted(set(changes) - set(params.datasets)):
        plans.append(
            DatasetPlan(dataset, REJECT, "; ".join(changes[dataset]), 0, RowStats())
        )
    return plans


def load_batch(
    store: BronzeStore,
    report: PreflightReport,
    params: BronzeParameters,
    ingestion_timestamp: datetime,
    attempt_id: str,
    clock: Callable[[], datetime],
) -> list[dict[str, Any]]:
    """Load every verified dataset of the batch; return the per-dataset summary.

    Nothing is written unless every dataset's plan is LOAD, RECOVER or SKIP.
    Each file is loaded in chunks keyed by (batch, file, position); a STARTED
    event is saved before the first row and COMPLETED only after the persisted
    batch rows match the manifest, so an interruption is recovered on rerun.
    """
    plans = plan_batch(store, report, params)
    summary = [_planned_row(params, report, plan) for plan in plans]
    blocked = [p for p in plans if p.action in {REJECT, INCONSISTENT}]
    if blocked:
        detail = "; ".join(f"{p.dataset}: {p.reason}" for p in blocked)
        raise BronzeLoadError(f"batch not loaded: {detail}", summary)

    store.ensure_tables(params.datasets)
    manifest = report.manifest
    assert manifest is not None
    summary = []
    for plan in plans:
        verified = report.files[plan.dataset]
        entry = verified.entry
        if plan.action in {LOAD, RECOVER}:
            store.record_delivery(
                delivery_event(manifest, entry, STARTED, attempt_id, clock())
            )
            rows = bronze_rows(
                verified.path,
                plan.dataset,
                params.batch_id,
                ingestion_timestamp,
                params.chunk_size,
            )
            for chunk in chunked(rows, params.chunk_size):
                store.insert_rows(
                    plan.dataset, chunk, skip_existing=plan.action == RECOVER
                )
            if file_sha256(verified.path) != entry["sha256"]:
                raise BronzeLoadError(
                    f"{plan.dataset}: file changed during the load; rerun preflight",
                    summary,
                )
        after = store.row_stats(plan.dataset, params.batch_id, entry["file"])
        problems = batch_row_problems(after, plan.expected)
        row = summary_row(
            params.batch_id,
            plan.dataset,
            plan.expected,
            verified.counted,
            plan.before.count,
            after.count,
            FAIL if problems else PASS,
            REPLAY_STATUS[plan.action],
        )
        summary.append(row)
        if problems:
            raise BronzeLoadError(f"{plan.dataset}: " + "; ".join(problems), summary)
        if plan.action != SKIP:
            store.record_delivery(
                delivery_event(
                    manifest, entry, COMPLETED, attempt_id, clock(), after.count
                )
            )
    return summary + _not_in_mode_rows(params)


def _planned_row(
    params: BronzeParameters, report: PreflightReport, plan: DatasetPlan
) -> dict[str, Any]:
    verified = report.files.get(plan.dataset)
    blocked = plan.action in {REJECT, INCONSISTENT}
    return summary_row(
        params.batch_id,
        plan.dataset,
        plan.expected,
        verified.counted if verified else None,
        plan.before.count,
        plan.before.count,
        FAIL if blocked else SKIPPED,
        REPLAY_STATUS[plan.action],
    )


def _not_in_mode_rows(params: BronzeParameters) -> list[dict[str, Any]]:
    return [
        summary_row(params.batch_id, dataset)
        for dataset in DATASETS
        if dataset not in params.datasets
    ]


def format_rows(rows: Sequence[Mapping[str, Any]]) -> str:
    """A plain-text table, for printing where display() is not available."""
    if not rows:
        return "(no rows)"
    names = list(rows[0])
    cells = [[("" if r[n] is None else str(r[n])) for n in names] for r in rows]
    widths = [max(len(n), *(len(c[i]) for c in cells)) for i, n in enumerate(names)]
    out = io.StringIO()
    out.write("  ".join(n.ljust(w) for n, w in zip(names, widths, strict=True)))
    for row in cells:
        padded = (c.ljust(w) for c, w in zip(row, widths, strict=True))
        out.write("\n" + "  ".join(padded))
    return out.getvalue()


def column_problems(
    actual: Sequence[tuple[str, str]], expected: Sequence[tuple[str, str]]
) -> list[str]:
    """Differences between an existing table's columns and the expected layout.

    Names, order and Spark SQL types must match exactly; an existing table
    with another layout is never written to, so unrelated or drifted tables
    are left untouched.
    """
    if list(actual) == list(expected):
        return []
    actual_map, expected_map = dict(actual), dict(expected)
    problems = []
    if missing := [n for n in expected_map if n not in actual_map]:
        problems.append("missing columns: " + ", ".join(missing))
    if extra := [n for n in actual_map if n not in expected_map]:
        problems.append("unexpected columns: " + ", ".join(extra))
    for name, kind in expected_map.items():
        if name in actual_map and actual_map[name] != kind:
            problems.append(f"{name} is {actual_map[name]}, expected {kind}")
    if not problems:
        problems.append("columns are in a different order")
    return problems


def expected_columns(dataset: str | None) -> list[tuple[str, str]]:
    """Expected layout of a dataset's Bronze table, or of the delivery table."""
    return list(DELIVERY_COLUMNS) if dataset is None else bronze_columns(dataset)


def run_preflight(
    raw: Mapping[str, str],
    spark_available: bool,
    namespace_checks: Callable[[BronzeParameters], list[Check]],
    store_factory: Callable[[BronzeParameters], BronzeStore],
) -> tuple[BronzeParameters | None, PreflightReport]:
    """Every check the notebooks run before loading, in dependency order.

    1. Spark session and parameters.
    2. Catalog, schemas and volume (supplied by the caller: Spark in Databricks).
    3. Batch folder, manifest, file names, sizes, SHA-256 and record counts.
    4. Existing table compatibility and the replay decision per dataset.

    A failed step marks the steps that depend on it as SKIPPED. 01_bronze calls
    this itself, so a load can never bypass verification.
    """
    report = PreflightReport()
    if not report.add(
        "spark.session",
        PASS if spark_available else FAIL,
        "existing notebook session" if spark_available else "no spark session",
    ):
        report.add("remaining.checks", SKIPPED, "spark session unavailable")
        return None, report

    params, errors = parse_parameters(raw)
    for error in errors:
        report.add("parameters", FAIL, error)
    if params is None:
        report.add("remaining.checks", SKIPPED, "parameters invalid")
        return None, report
    report.add(
        "parameters",
        PASS,
        f"catalog {params.catalog}, bronze schema {params.schemas['bronze']}, "
        f"audit schema {params.schemas['audit']}, profile {params.profile}, "
        f"reporting date {params.reporting_date.isoformat()}",
    )

    environment = namespace_checks(params)
    report.checks.extend(environment)
    if any(check.status == FAIL for check in environment):
        report.add("batch.checks", SKIPPED, "namespace or volume unavailable")
        return params, report

    preflight_batch(params, report)
    if not report.ok:
        report.add("replay.decision", SKIPPED, "batch verification failed")
        return params, report

    store = store_factory(params)
    compatible = True
    for dataset in (*params.datasets, None):
        problems = store.table_problems(dataset)
        label = dataset or DELIVERY_TABLE
        table = params.table_name(dataset) if dataset else params.delivery_table
        if problems:
            compatible = False
            report.add("table.compatible", FAIL, "; ".join(problems), label)
        else:
            report.add("table.compatible", PASS, table, label)
    if not compatible:
        report.add("replay.decision", SKIPPED, "incompatible tables")
        return params, report

    for plan in plan_batch(store, report, params):
        blocked = plan.action in {REJECT, INCONSISTENT}
        report.add(
            "replay.decision",
            FAIL if blocked else PASS,
            f"{plan.action}: {plan.reason}",
            plan.dataset,
        )
    return params, report
