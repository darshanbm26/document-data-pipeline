"""Silver rules, preflight decisions and a reference engine (T7, no Spark).

A plain Python module beside ``02_silver.py``, following the T6 layout:
``silver_support.py`` holds everything that can be decided without Spark, and
``silver_spark.py`` applies it with PySpark and Delta in Databricks.

One set of rules, two engines
-----------------------------
The Silver rules are written once, as data (``DATASETS`` below): the fields,
their types, which are required, the allowed statuses, the row checks and
their reason codes, the business keys and the update-time column. Two engines
read those specs:

- ``silver_spark`` compiles them into native Spark column expressions
  (no Python UDFs, no row-by-row driver processing) for the real batch.
- ``run_reference`` below evaluates them in plain Python. Local pytest uses it,
  because PySpark is not installed locally. In Databricks, ``02_silver`` runs
  both engines on the synthetic probe batch in ``PROBE_INPUTS`` and refuses
  to write if their results differ (``compare_results``).

Only the primitive conversions (trim, date, timestamp, integer, boolean, JSON
details) and the set operations (windows, joins) exist in both engines; the
dataset rules, reason codes and decision order are shared.

Isolation (architecture sections 2, 9 and 17)
---------------------------------------------
Bronze holds every delivery side by side. Silver reads only the rows of the
requested batch (``_batch_id`` and the delivered ``_source_file``). A Silver
namespace (catalog, silver schema, table prefix) holds the current state of
ONE source scenario, identified by the batch's profile and variant, and the
run log refuses to put another scenario into it. The demo and the small
fixtures are separate synthetic organisations, so each gets its own namespace
and their rows never meet in a join, a deduplication or a current-row choice.
Inside a namespace, current rows are chosen by business key and source update
time only; the batch ID is lineage, never part of the key.
"""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any, Protocol

try:  # Databricks: the module sits beside the notebook, as in T6.
    import bronze_support as bs
except ModuleNotFoundError:  # Local pytest imports the repository package.
    from notebooks import bronze_support as bs

# ---------------------------------------------------------------------------
# Parameters and names
# ---------------------------------------------------------------------------

SCHEMA_ROLES = ("bronze", "silver", "audit")
PARAMETER_NAMES = (
    "catalog",
    "schema_mapping",
    "profile",
    "batch_id",
    "reporting_date",
    "table_prefix",
    "run_id",
)
QUARANTINE_TABLE = "quarantine_records"
RUN_TABLE = "silver_runs"
UTC_ZONE = "UTC"

PASS, FAIL, SKIPPED = bs.PASS, bs.FAIL, bs.SKIPPED


class SilverError(Exception):
    """A Silver problem that must stop the notebook before or during writes."""


@dataclass(frozen=True)
class SilverParameters:
    catalog: str
    schemas: dict[str, str]
    profile: str
    batch_id: str
    reporting_date: date
    run_id: str
    table_prefix: str = ""

    @property
    def mode(self) -> str:
        return bs.PROFILE_MODES[self.profile]

    @property
    def datasets(self) -> tuple[str, ...]:
        return bs.MODE_DATASETS[self.mode]

    def bronze_table(self, dataset: str) -> str:
        return bs.quote_name(
            self.catalog, self.schemas["bronze"], self.table_prefix + dataset
        )

    @property
    def delivery_table(self) -> str:
        return bs.quote_name(
            self.catalog, self.schemas["audit"], self.table_prefix + bs.DELIVERY_TABLE
        )

    def silver_table(self, dataset: str) -> str:
        """Silver table of a dataset, or of ``quarantine_records``."""
        return bs.quote_name(
            self.catalog, self.schemas["silver"], self.table_prefix + dataset
        )

    @property
    def run_table(self) -> str:
        return bs.quote_name(
            self.catalog, self.schemas["audit"], self.table_prefix + RUN_TABLE
        )

    @property
    def namespace(self) -> str:
        """Identity of the Silver namespace recorded in the run log."""
        return f"{self.catalog}.{self.schemas['silver']}.{self.table_prefix}"


def parse_parameters(
    raw: Mapping[str, str], new_run_id: Callable[[], str]
) -> tuple[SilverParameters | None, list[str]]:
    """Validate the 02_silver widgets. Returns (parameters, errors).

    ``run_id`` is optional: empty means a new ID from ``new_run_id``. Every
    identifier must be a simple name so it can be backtick-quoted safely.
    """
    errors: list[str] = []
    value = {name: str(raw.get(name, "") or "").strip() for name in PARAMETER_NAMES}

    catalog = value["catalog"]
    if not bs.IDENTIFIER_PATTERN.fullmatch(catalog):
        errors.append("catalog is required and must be a simple identifier")

    schemas: dict[str, str] = {}
    try:
        mapping = json.loads(value["schema_mapping"])
    except ValueError:
        mapping = None
    if not isinstance(mapping, dict):
        errors.append(
            'schema_mapping must be a JSON object like {"bronze": "bronze", '
            '"silver": "silver", "audit": "audit"}'
        )
    else:
        for role in SCHEMA_ROLES:
            name = mapping.get(role)
            if not isinstance(name, str) or not bs.IDENTIFIER_PATTERN.fullmatch(name):
                errors.append(f"schema_mapping.{role} must be a simple identifier")
            else:
                schemas[role] = name
        for role, name in mapping.items():
            if role not in SCHEMA_ROLES and not (
                isinstance(name, str) and bs.IDENTIFIER_PATTERN.fullmatch(name)
            ):
                errors.append(f"schema_mapping.{role} must be a simple identifier")
        if len(schemas) == len(SCHEMA_ROLES):
            if schemas["silver"] in {schemas["bronze"], schemas["audit"]}:
                errors.append(
                    "schema_mapping.silver must differ from the bronze and audit "
                    "schemas, so Silver tables never share a namespace with them"
                )

    profile = value["profile"]
    if profile not in bs.PROFILE_MODES:
        errors.append(f"profile must be one of {', '.join(bs.PROFILE_MODES)}")

    batch_id = value["batch_id"]
    if not bs.BATCH_ID_PATTERN.fullmatch(batch_id):
        errors.append(
            "batch_id must be 1-64 letters, digits, '-' or '_' starting with a "
            "letter or digit"
        )

    reporting_date: date | None = None
    try:
        if len(value["reporting_date"]) != 10:
            raise ValueError
        reporting_date = date.fromisoformat(value["reporting_date"])
    except ValueError:
        errors.append("reporting_date must be a date like 2026-12-30")

    prefix = value["table_prefix"]
    if prefix and not bs.IDENTIFIER_PATTERN.fullmatch(prefix):
        errors.append("table_prefix must be empty or a simple identifier")

    run_id = value["run_id"] or new_run_id()
    if not bs.RUN_ID_PATTERN.fullmatch(run_id):
        errors.append("run_id must be empty or 32 lowercase hexadecimal characters")

    if errors:
        return None, errors
    assert reporting_date is not None
    return (
        SilverParameters(
            catalog=catalog,
            schemas=schemas,
            profile=profile,
            batch_id=batch_id,
            reporting_date=reporting_date,
            run_id=run_id,
            table_prefix=prefix,
        ),
        [],
    )


# ---------------------------------------------------------------------------
# Silver contract: fields, rules and reason codes (architecture 3, 5, 18)
# ---------------------------------------------------------------------------

# Field kinds. Each kind has one conversion in each engine.
TEXT = "text"  # trimmed text; empty becomes NULL
CODE = "code"  # trimmed and upper-cased, not validated (e.g. activity_type)
STATUS = "status"  # trimmed, upper-cased, aliases mapped, must be allowed
NAME = "name"  # trimmed text with documented name aliases (HR)
DATE = "date"
TIMESTAMP = "timestamp"
INT = "int"
BIGINT = "bigint"
BOOLEAN = "boolean"
DETAILS = "details"  # nested JSON object, flattened into three columns

SILVER_TYPES = {
    TEXT: "string",
    CODE: "string",
    STATUS: "string",
    NAME: "string",
    DATE: "date",
    TIMESTAMP: "timestamp",
    INT: "int",
    BIGINT: "bigint",
    BOOLEAN: "boolean",
}

# Reason codes stored in quarantine_records.reason_codes.
MISSING_PRIMARY_ID = "MISSING_PRIMARY_ID"
MISSING_REQUIRED_FIELD = "MISSING_REQUIRED_FIELD"
INVALID_DATE = "INVALID_DATE"
INVALID_TIMESTAMP = "INVALID_TIMESTAMP"
INVALID_INTEGER = "INVALID_INTEGER"
INVALID_BOOLEAN = "INVALID_BOOLEAN"
INVALID_STATUS = "INVALID_STATUS"
INVALID_DETAILS = "INVALID_DETAILS"
NONPOSITIVE_VERSION = "NONPOSITIVE_VERSION"
NONPOSITIVE_RETENTION = "NONPOSITIVE_RETENTION"
NEGATIVE_SIZE = "NEGATIVE_SIZE"
EXIT_BEFORE_JOINING = "EXIT_BEFORE_JOINING"
EXPIRY_BEFORE_CREATION = "EXPIRY_BEFORE_CREATION"
INVERTED_RETENTION_DATES = "INVERTED_RETENTION_DATES"
CONFLICTING_TIE = "CONFLICTING_TIE"
DUPLICATE_VERSION_NUMBER = "DUPLICATE_VERSION_NUMBER"
DUPLICATE_DOCUMENT_REGISTRATION = "DUPLICATE_DOCUMENT_REGISTRATION"

INVALID_REASON = {
    DATE: INVALID_DATE,
    TIMESTAMP: INVALID_TIMESTAMP,
    INT: INVALID_INTEGER,
    BIGINT: INVALID_INTEGER,
    BOOLEAN: INVALID_BOOLEAN,
    STATUS: INVALID_STATUS,
    DETAILS: INVALID_DETAILS,
}

# Warning codes kept on accepted rows (warning_codes). Warnings never reject.
UNKNOWN_DEPARTMENT = "UNKNOWN_DEPARTMENT"
UNKNOWN_DEPARTMENT_HEAD = "UNKNOWN_DEPARTMENT_HEAD"
MISSING_PARENT_DOCUMENT = "MISSING_PARENT_DOCUMENT"
VERSION_GAP = "VERSION_GAP"
UNKNOWN_MODIFIER = "UNKNOWN_MODIFIER"
UNKNOWN_DOCUMENT = "UNKNOWN_DOCUMENT"
UNKNOWN_VERSION = "UNKNOWN_VERSION"
UNKNOWN_ACTOR = "UNKNOWN_ACTOR"

# owner_flag values (section 18), evaluated in this order.
MISSING_OWNER = "MISSING_OWNER"
INVALID_OWNER = "INVALID_OWNER"
INACTIVE_OWNER = "INACTIVE_OWNER"
VALID = "VALID"
INACTIVE_EMPLOYMENT_STATUSES = ("RESIGNED", "TERMINATED")

# Row categories for received = accepted + duplicate + superseded + rejected.
ACCEPTED = "ACCEPTED"
DUPLICATE = "DUPLICATE"
SUPERSEDED = "SUPERSEDED"
REJECTED = "REJECTED"
CATEGORIES = (ACCEPTED, DUPLICATE, SUPERSEDED, REJECTED)

# Section 18 status vocabularies. Spellings are normalized by trimming and
# upper-casing before the check; no other status aliases are documented.
DEPARTMENT_STATUSES = ("ACTIVE", "INACTIVE")
EMPLOYMENT_STATUSES = ("ACTIVE", "RESIGNED", "TERMINATED")
DOCUMENT_STATUSES = ("DRAFT", "PENDING", "ACTIVE", "EXPIRED", "ARCHIVED")

# "Map HR aliases" (section 18, departments). Project assumption: whole
# department names that mean the HR function are stored as "HR", matched
# after trimming, collapsing inner whitespace and upper-casing.
HR_NAME_ALIASES = {
    "HR": "HR",
    "H.R.": "HR",
    "HUMAN RESOURCES": "HR",
    "HUMAN RESOURCE": "HR",
}

# Legal-hold spellings accepted by section 18 (case-insensitive, trimmed).
TRUE_VALUES = ("true", "yes", "1")
FALSE_VALUES = ("false", "no", "0")

# Regular expressions shared by both engines (Java and Python read them the
# same way: explicit ASCII classes, no \d or \s).
WHITESPACE_CLASS = r"[ \t\n\x0B\f\r]"
TRIM_PATTERN = rf"^{WHITESPACE_CLASS}+|{WHITESPACE_CLASS}+$"
INNER_SPACE_PATTERN = rf"{WHITESPACE_CLASS}+"
DATE_PATTERN = r"^[1-9][0-9]{3}-[0-9]{2}-[0-9]{2}$"
# UTC only: a Z or +00:00 designator is required (sections 3 and 12).
TIMESTAMP_PATTERN = (
    r"^[1-9][0-9]{3}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(\.[0-9]{1,6})?(Z|\+00:00)$"
)
INT_PATTERN = r"^-?[0-9]{1,10}$"
BIGINT_PATTERN = r"^-?[0-9]{1,19}$"
INT_RANGE = (-(2**31), 2**31 - 1)
BIGINT_RANGE = (-(2**63), 2**63 - 1)

DETAIL_FIELDS = (
    ("previous_status", CODE),
    ("new_status", CODE),
    ("comments", TEXT),
)


@dataclass(frozen=True)
class FieldSpec:
    name: str
    kind: str
    required: bool = True
    allowed: tuple[str, ...] = ()


@dataclass(frozen=True)
class RowRule:
    """A cross-field or range check. It applies only when its values parsed.

    - ``positive``: value > 0
    - ``nonnegative``: value >= 0
    - ``not_before``: value >= other (a timestamp is compared by its UTC date)
    """

    reason: str
    kind: str
    field: str
    other: str | None = None


@dataclass(frozen=True)
class DatasetSpec:
    name: str
    key: tuple[str, ...]
    fields: tuple[FieldSpec, ...]
    order_by: str | None  # source update time; None for immutable history
    rules: tuple[RowRule, ...] = ()
    # A second uniqueness rule across current rows: (fields, reason).
    unique: tuple[tuple[str, ...], str] | None = None

    @property
    def source_system(self) -> str:
        return bs.DATASETS[self.name].source_system

    @property
    def source_file(self) -> str:
        return bs.DATASETS[self.name].file_name

    @property
    def file_format(self) -> str:
        return bs.DATASETS[self.name].file_format


def _f(name: str, kind: str, required: bool = True, allowed=()) -> FieldSpec:
    return FieldSpec(name, kind, required, tuple(allowed))


DATASETS: dict[str, DatasetSpec] = {
    spec.name: spec
    for spec in (
        DatasetSpec(
            "departments",
            ("department_id",),
            (
                _f("department_id", TEXT),
                _f("department_name", NAME),
                _f("business_unit", TEXT),
                _f("department_head_id", TEXT, required=False),
                _f("location", TEXT),
                _f("department_status", STATUS, allowed=DEPARTMENT_STATUSES),
                _f("created_date", DATE),
                _f("last_updated", TIMESTAMP),
            ),
            order_by="last_updated",
        ),
        DatasetSpec(
            "employees",
            ("employee_id",),
            (
                _f("employee_id", TEXT),
                _f("employee_name", TEXT),
                _f("department_id", TEXT),
                _f("designation", TEXT),
                _f("location", TEXT),
                _f("joining_date", DATE),
                _f("employment_status", STATUS, allowed=EMPLOYMENT_STATUSES),
                _f("exit_date", DATE, required=False),
                _f("last_updated", TIMESTAMP),
            ),
            order_by="last_updated",
            rules=(
                RowRule(EXIT_BEFORE_JOINING, "not_before", "exit_date", "joining_date"),
            ),
        ),
        DatasetSpec(
            "documents",
            ("document_id",),
            (
                _f("document_id", TEXT),
                _f("document_name", TEXT),
                _f("document_type", TEXT),
                _f("department_id", TEXT),
                _f("owner_id", TEXT, required=False),
                _f("created_date", TIMESTAMP),
                _f("updated_date", TIMESTAMP),
                _f("expiry_date", DATE, required=False),
                _f("document_status", STATUS, allowed=DOCUMENT_STATUSES),
                _f("current_version", INT),
                _f("file_format", TEXT),
                _f("file_size_kb", BIGINT),
            ),
            order_by="updated_date",
            rules=(
                RowRule(NONPOSITIVE_VERSION, "positive", "current_version"),
                RowRule(NEGATIVE_SIZE, "nonnegative", "file_size_kb"),
                RowRule(
                    EXPIRY_BEFORE_CREATION, "not_before", "expiry_date", "created_date"
                ),
            ),
        ),
        DatasetSpec(
            "document_versions",
            ("version_id",),
            (
                _f("version_id", TEXT),
                _f("document_id", TEXT),
                _f("version_number", INT),
                _f("modified_by", TEXT),
                _f("modified_date", TIMESTAMP),
                _f("file_size_kb", BIGINT),
                _f("change_description", TEXT, required=False),
            ),
            order_by=None,
            rules=(
                RowRule(NONPOSITIVE_VERSION, "positive", "version_number"),
                RowRule(NEGATIVE_SIZE, "nonnegative", "file_size_kb"),
            ),
            unique=(("document_id", "version_number"), DUPLICATE_VERSION_NUMBER),
        ),
        DatasetSpec(
            "records",
            ("record_id",),
            (
                _f("record_id", TEXT),
                _f("document_id", TEXT),
                _f("retention_years", INT),
                _f("classification", CODE),
                _f("archive_status", CODE),
                _f("legal_hold", BOOLEAN),
                _f("retention_start_date", DATE),
                _f("retention_end_date", DATE),
                _f("last_updated", TIMESTAMP),
            ),
            order_by="last_updated",
            rules=(
                RowRule(NONPOSITIVE_RETENTION, "positive", "retention_years"),
                RowRule(
                    INVERTED_RETENTION_DATES,
                    "not_before",
                    "retention_end_date",
                    "retention_start_date",
                ),
            ),
            unique=(("document_id",), DUPLICATE_DOCUMENT_REGISTRATION),
        ),
        DatasetSpec(
            "document_activities",
            ("activity_id",),
            (
                _f("activity_id", TEXT),
                _f("document_id", TEXT),
                _f("workflow_id", TEXT, required=False),
                _f("version_number", INT),
                _f("activity_type", CODE),
                _f("performed_by", TEXT),
                _f("activity_timestamp", TIMESTAMP),
                _f("details", DETAILS, required=False),
            ),
            order_by=None,
        ),
    )
}

# Dependency order (section 16): reference data first, then documents, then
# the datasets that reference documents.
DATASET_ORDER = tuple(bs.DATASETS)
assert tuple(DATASETS) == DATASET_ORDER

LINEAGE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("batch_id", "string"),
    ("source_system", "string"),
    ("source_file", "string"),
    ("source_row_position", "bigint"),
)
WARNING_COLUMN = "warning_codes"
RUN_ID_COLUMN = "silver_run_id"
DERIVED_COLUMNS: dict[str, tuple[tuple[str, str], ...]] = {
    "documents": (("owner_flag", "string"),),
    "document_versions": (("is_latest_version", "boolean"),),
}


def business_columns(dataset: str) -> list[tuple[str, str]]:
    """Typed source fields of a Silver table; nested details are flattened."""
    columns: list[tuple[str, str]] = []
    for spec in DATASETS[dataset].fields:
        if spec.kind == DETAILS:
            columns.extend((name, SILVER_TYPES[kind]) for name, kind in DETAIL_FIELDS)
        else:
            columns.append((spec.name, SILVER_TYPES[spec.kind]))
    return columns


def business_names(dataset: str) -> list[str]:
    return [name for name, _ in business_columns(dataset)]


def silver_columns(dataset: str) -> list[tuple[str, str]]:
    """Exact layout of a Silver dataset table, in order."""
    return (
        business_columns(dataset)
        + list(DERIVED_COLUMNS.get(dataset, ()))
        + [(WARNING_COLUMN, "array<string>")]
        + list(LINEAGE_COLUMNS)
        + [(RUN_ID_COLUMN, "string")]
    )


QUARANTINE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("run_id", "string"),
    ("batch_id", "string"),
    ("dataset", "string"),
    ("source_system", "string"),
    ("source_file", "string"),
    ("source_row_position", "bigint"),
    ("key_field", "string"),
    ("business_key", "string"),
    ("reason_codes", "array<string>"),
    ("payload_format", "string"),
    ("original_payload", "string"),
    ("quarantined_utc", "timestamp"),
)
# One quarantine row per rejected source row, whatever the number of reasons.
QUARANTINE_KEY = ("batch_id", "dataset", "source_file", "source_row_position")

PAYLOAD_FORMATS = {
    bs.CSV: "CSV_FIELDS_JSON",
    bs.PARQUET: "PARQUET_ROW_JSON",
    bs.JSONL: "JSONL_LINE",
}

RUN_COLUMNS: tuple[tuple[str, str], ...] = (
    ("run_id", "string"),
    ("batch_id", "string"),
    ("profile", "string"),
    ("variant", "string"),
    ("mode", "string"),
    ("silver_namespace", "string"),
    ("dataset", "string"),
    ("status", "string"),
    ("received", "bigint"),
    ("accepted", "bigint"),
    ("duplicate", "bigint"),
    ("superseded", "bigint"),
    ("rejected", "bigint"),
    ("warning_rows", "bigint"),
    ("inserted", "bigint"),
    ("updated", "bigint"),
    ("unchanged", "bigint"),
    ("quarantine_inserted", "bigint"),
    ("detail", "string"),
    ("event_utc", "timestamp"),
)
RUN_ALL = "ALL"
STARTED, COMPLETED, FAILED = "STARTED", "COMPLETED", "FAILED"


def expected_table_columns(table: str) -> list[tuple[str, str]]:
    """Layout of any table 02_silver writes: datasets, quarantine or run log."""
    if table == QUARANTINE_TABLE:
        return list(QUARANTINE_COLUMNS)
    if table == RUN_TABLE:
        return list(RUN_COLUMNS)
    return silver_columns(table)


# ---------------------------------------------------------------------------
# Reference engine: primitive conversions
# ---------------------------------------------------------------------------

_TRIM = re.compile(TRIM_PATTERN)
_INNER = re.compile(INNER_SPACE_PATTERN)


def clean_text(value: Any) -> str | None:
    """Trim surrounding whitespace; an empty result is a missing value."""
    if value is None:
        return None
    text = _TRIM.sub("", str(value))
    return text or None


def to_utc_date(value: datetime) -> date:
    return value.astimezone(UTC).date()


def _parse_date(text: str) -> date | None:
    if not re.fullmatch(DATE_PATTERN, text):
        return None
    try:
        return date.fromisoformat(text)
    except ValueError:  # impossible calendar dates such as 2027-02-30
        return None


def _parse_timestamp(text: str) -> datetime | None:
    if not re.fullmatch(TIMESTAMP_PATTERN, text):
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(UTC)
    except ValueError:
        return None


def _parse_integer(text: str, pattern: str, bounds: tuple[int, int]) -> int | None:
    if not re.fullmatch(pattern, text):
        return None
    number = int(text)
    return number if bounds[0] <= number <= bounds[1] else None


def _parse_boolean(text: str) -> bool | None:
    lowered = text.lower()
    if lowered in TRUE_VALUES:
        return True
    if lowered in FALSE_VALUES:
        return False
    return None


def _parse_details(text: str) -> dict[str, str | None] | None:
    try:
        value = json.loads(text)
    except ValueError:
        return None
    if not isinstance(value, dict):
        return None
    flat: dict[str, str | None] = {}
    for name, kind in DETAIL_FIELDS:
        cleaned = clean_text(bs.json_text(value.get(name)))
        flat[name] = cleaned.upper() if kind == CODE and cleaned else cleaned
    return flat


def convert(spec: FieldSpec, raw: Any) -> tuple[Any, str | None]:
    """One field: (Silver value, reason code or None).

    Parquet values arrive already typed and are passed through (strings are
    trimmed); text from CSV and JSON Lines is parsed strictly.
    """
    if raw is None or isinstance(raw, str):
        text = clean_text(raw)
        if text is None:
            if spec.kind == DETAILS:
                return {name: None for name, _ in DETAIL_FIELDS}, None
            return None, None
    else:  # typed Parquet value: date, timestamp or integer
        return (raw.astimezone(UTC) if isinstance(raw, datetime) else raw), None

    kind = spec.kind
    if kind == TEXT:
        return text, None
    if kind == CODE:
        return text.upper(), None
    if kind == NAME:
        alias = _INNER.sub(" ", text).upper()
        return HR_NAME_ALIASES.get(alias, text), None
    if kind == STATUS:
        status = text.upper()
        if spec.allowed and status not in spec.allowed:
            return None, INVALID_STATUS
        return status, None
    if kind == DATE:
        parsed: Any = _parse_date(text)
    elif kind == TIMESTAMP:
        parsed = _parse_timestamp(text)
    elif kind == INT:
        parsed = _parse_integer(text, INT_PATTERN, INT_RANGE)
    elif kind == BIGINT:
        parsed = _parse_integer(text, BIGINT_PATTERN, BIGINT_RANGE)
    elif kind == BOOLEAN:
        parsed = _parse_boolean(text)
    elif kind == DETAILS:
        parsed = _parse_details(text)
    else:  # pragma: no cover - specs are static
        raise ValueError(f"unknown field kind {kind}")
    return parsed, (INVALID_REASON[kind] if parsed is None else None)


def _comparable(value: Any) -> Any:
    return to_utc_date(value) if isinstance(value, datetime) else value


def rule_fails(rule: RowRule, values: Mapping[str, Any]) -> bool:
    value = values.get(rule.field)
    if value is None:
        return False
    if rule.kind == "positive":
        return value <= 0
    if rule.kind == "nonnegative":
        return value < 0
    other = values.get(rule.other or "")
    if other is None:
        return False
    return _comparable(value) < _comparable(other)


def jsonable(value: Any) -> Any:
    """Canonical JSON form used for payloads and for engine comparison."""
    if isinstance(value, datetime):
        return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, list | tuple):
        return [jsonable(item) for item in value]
    return value


def original_payload(dataset: str, bronze_row: Mapping[str, Any]) -> str:
    """Lossless source form of a Bronze row for quarantine_records.

    JSON Lines keep the original line. CSV and Parquet rows are stored as a
    JSON object of the untrimmed source fields in contract order (CSV fields
    are all text; Parquet timestamps keep microseconds in UTC).
    """
    spec = bs.DATASETS[dataset]
    if spec.file_format == bs.JSONL:
        return bronze_row[bs.RAW_PAYLOAD_COLUMN]
    payload = {name: jsonable(bronze_row.get(name)) for name in spec.fields}
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


# ---------------------------------------------------------------------------
# Reference engine: prepare, resolve, derive
# ---------------------------------------------------------------------------


@dataclass
class Prepared:
    """One Bronze row after conversion and row-level validation."""

    values: dict[str, Any]
    lineage: dict[str, Any]
    key_text: str | None
    reasons: list[str]
    payload: str
    payload_format: str

    @property
    def position(self) -> int:
        return self.lineage["source_row_position"]


def prepare_row(dataset: str, bronze_row: Mapping[str, Any]) -> Prepared:
    spec = DATASETS[dataset]
    values: dict[str, Any] = {}
    reasons: set[str] = set()
    for field_spec in spec.fields:
        value, reason = convert(field_spec, bronze_row.get(field_spec.name))
        if reason:
            reasons.add(reason)
        if field_spec.kind == DETAILS:
            values.update(value or {name: None for name, _ in DETAIL_FIELDS})
            continue
        if value is None and reason is None and field_spec.required:
            reasons.add(
                MISSING_PRIMARY_ID
                if field_spec.name in spec.key
                else MISSING_REQUIRED_FIELD
            )
        values[field_spec.name] = value
    reasons.update(rule.reason for rule in spec.rules if rule_fails(rule, values))
    key_text = values.get(spec.key[0])
    return Prepared(
        values=values,
        lineage={
            "batch_id": bronze_row[bs.BATCH_ID_COLUMN],
            "source_system": bronze_row[bs.SOURCE_SYSTEM_COLUMN],
            "source_file": bronze_row[bs.SOURCE_FILE_COLUMN],
            "source_row_position": bronze_row[bs.POSITION_COLUMN],
        },
        key_text=key_text if isinstance(key_text, str) else None,
        reasons=sorted(reasons),
        payload=original_payload(dataset, bronze_row),
        payload_format=PAYLOAD_FORMATS[spec.file_format],
    )


@dataclass
class Outcome:
    """Where one received row ended up."""

    prepared: Prepared
    category: str
    reasons: list[str] = field(default_factory=list)
    action: str | None = None  # INSERT, UPDATE or UNCHANGED for accepted rows


INSERT, UPDATE, UNCHANGED = "INSERT", "UPDATE", "UNCHANGED"


def _key(spec: DatasetSpec, values: Mapping[str, Any]) -> tuple:
    return tuple(values[name] for name in spec.key)


def _same_business(dataset: str, a: Mapping, b: Mapping) -> bool:
    return all(a.get(name) == b.get(name) for name in business_names(dataset))


def resolve(
    dataset: str,
    prepared: Sequence[Prepared],
    existing: Sequence[Mapping[str, Any]],
) -> tuple[list[Outcome], list[dict[str, Any]]]:
    """Classify every received row and build the new current state.

    Order of decisions (identical in silver_spark.resolve):

    1. A row with any row-level reason is REJECTED.
    2. Valid rows with identical business values are exact duplicates: the
       lowest source row position is kept, the others are DUPLICATE.
    3. Per business key, with an update-time column: rows older than the
       newest are SUPERSEDED; two or more different rows at the newest time
       are a conflicting tie and all are REJECTED (no winner is guessed).
       Without an update-time column (versions, activities) two different
       rows under one key are a conflicting tie.
    4. The winner is compared with the current Silver row of its key: none
       -> INSERT; older current row -> UPDATE; same time and values ->
       UNCHANGED; same time, other values -> REJECTED tie; newer current row
       -> SUPERSEDED. History datasets accept equal rows as UNCHANGED.
    5. The secondary uniqueness rule (records: one registration per
       document; versions: one row per document and version number) rejects
       every incoming winner that would share its value with another key.

    Existing current rows are never removed. The new state is the existing
    rows not replaced, plus the inserted and updated rows.
    """
    spec = DATASETS[dataset]
    names = business_names(dataset)
    outcomes: dict[int, Outcome] = {}
    valid: list[Prepared] = []
    for row in prepared:
        if row.reasons:
            outcomes[row.position] = Outcome(row, REJECTED, list(row.reasons))
        else:
            valid.append(row)

    seen: dict[tuple, Prepared] = {}
    candidates: list[Prepared] = []
    for row in sorted(valid, key=lambda r: r.position):
        signature = tuple(row.values[name] for name in names)
        if signature in seen:
            outcomes[row.position] = Outcome(row, DUPLICATE)
        else:
            seen[signature] = row
            candidates.append(row)

    by_key: dict[tuple, list[Prepared]] = defaultdict(list)
    for row in candidates:
        by_key[_key(spec, row.values)].append(row)

    winners: list[Prepared] = []
    for rows in by_key.values():
        if spec.order_by:
            newest = max(row.values[spec.order_by] for row in rows)
            at_newest = [r for r in rows if r.values[spec.order_by] == newest]
            for row in rows:
                if row.values[spec.order_by] < newest:
                    outcomes[row.position] = Outcome(row, SUPERSEDED)
        else:
            at_newest = rows
        if len(at_newest) > 1:
            for row in at_newest:
                outcomes[row.position] = Outcome(row, REJECTED, [CONFLICTING_TIE])
        else:
            winners.extend(at_newest)

    current = {_key(spec, row): row for row in existing}
    accepted: list[Prepared] = []
    for row in winners:
        old = current.get(_key(spec, row.values))
        if old is None:
            action = INSERT
        elif spec.order_by and old[spec.order_by] > row.values[spec.order_by]:
            outcomes[row.position] = Outcome(row, SUPERSEDED)
            continue
        elif spec.order_by and old[spec.order_by] < row.values[spec.order_by]:
            action = UPDATE
        elif _same_business(dataset, old, row.values):
            action = UNCHANGED
        else:
            outcomes[row.position] = Outcome(row, REJECTED, [CONFLICTING_TIE])
            continue
        outcomes[row.position] = Outcome(row, ACCEPTED, action=action)
        accepted.append(row)

    if spec.unique:
        fields, reason = spec.unique
        accepted_keys = {_key(spec, row.values) for row in accepted}
        owners: dict[tuple, set[tuple]] = defaultdict(set)
        for old in existing:
            if _key(spec, old) not in accepted_keys:
                owners[tuple(old[name] for name in fields)].add(_key(spec, old))
        for row in accepted:
            owners[tuple(row.values[name] for name in fields)].add(
                _key(spec, row.values)
            )
        clashing = {value for value, keys in owners.items() if len(keys) > 1}
        kept = []
        for row in accepted:
            if tuple(row.values[name] for name in fields) in clashing:
                outcomes[row.position] = Outcome(row, REJECTED, [reason])
            else:
                kept.append(row)
        accepted = kept

    changed = {
        _key(spec, row.values): row
        for row in accepted
        if outcomes[row.position].action in {INSERT, UPDATE}
    }
    state = [
        {name: old[name] for name, _ in silver_columns(dataset)}
        for old in existing
        if _key(spec, old) not in changed
    ]
    for row in changed.values():
        state.append({**row.values, **row.lineage, RUN_ID_COLUMN: None})
    ordered = [outcomes[row.position] for row in prepared]
    return ordered, state


def _ids(rows: Iterable[Mapping[str, Any]], name: str) -> set:
    return {row[name] for row in rows}


def derive(states: dict[str, list[dict[str, Any]]]) -> None:
    """Recompute flags from the full current state, in place.

    Flags depend on other datasets, so they are recomputed for every current
    row on every run: an employee who resigns changes the owner_flag of an
    unchanged document (section 18).
    """
    employees = {row["employee_id"]: row for row in states.get("employees", [])}
    departments = _ids(states.get("departments", []), "department_id")
    documents = _ids(states.get("documents", []), "document_id")
    versions = {
        (row["document_id"], row["version_number"])
        for row in states.get("document_versions", [])
    }

    def codes(*pairs: tuple[bool, str]) -> list[str]:
        return sorted(code for failed, code in pairs if failed)

    for row in states.get("departments", []):
        head = row["department_head_id"]
        row[WARNING_COLUMN] = codes(
            (head is not None and head not in employees, UNKNOWN_DEPARTMENT_HEAD)
        )
    for row in states.get("employees", []):
        row[WARNING_COLUMN] = codes(
            (row["department_id"] not in departments, UNKNOWN_DEPARTMENT)
        )
    for row in states.get("documents", []):
        row["owner_flag"] = owner_flag(row["owner_id"], employees)
        row[WARNING_COLUMN] = codes(
            (row["department_id"] not in departments, UNKNOWN_DEPARTMENT)
        )
    latest: dict[str, int] = {}
    for document_id, number in versions:
        latest[document_id] = max(number, latest.get(document_id, number))
    for row in states.get("document_versions", []):
        number = row["version_number"]
        row["is_latest_version"] = number == latest[row["document_id"]]
        row[WARNING_COLUMN] = codes(
            (row["document_id"] not in documents, MISSING_PARENT_DOCUMENT),
            (
                number > 1 and (row["document_id"], number - 1) not in versions,
                VERSION_GAP,
            ),
            (row["modified_by"] not in employees, UNKNOWN_MODIFIER),
        )
    for row in states.get("records", []):
        row[WARNING_COLUMN] = []
    for row in states.get("document_activities", []):
        row[WARNING_COLUMN] = codes(
            (row["document_id"] not in documents, UNKNOWN_DOCUMENT),
            (
                (row["document_id"], row["version_number"]) not in versions,
                UNKNOWN_VERSION,
            ),
            (row["performed_by"] not in employees, UNKNOWN_ACTOR),
        )


def owner_flag(owner_id: str | None, employees: Mapping[str, Mapping]) -> str:
    """Section 18: MISSING, INVALID (unknown), INACTIVE (known inactive), VALID."""
    if owner_id is None:
        return MISSING_OWNER
    employee = employees.get(owner_id)
    if employee is None:
        return INVALID_OWNER
    if employee["employment_status"] in INACTIVE_EMPLOYMENT_STATUSES:
        return INACTIVE_OWNER
    return VALID


# ---------------------------------------------------------------------------
# Accounting (section 19)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Accounting:
    dataset: str
    received: int = 0
    accepted: int = 0
    duplicate: int = 0
    superseded: int = 0
    rejected: int = 0
    warning_rows: int = 0
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    quarantine_inserted: int = 0

    def as_row(self) -> dict[str, Any]:
        return dict(self.__dict__)


def balance_problems(counts: Accounting) -> list[str]:
    """received must equal accepted + duplicate + superseded + rejected."""
    total = counts.accepted + counts.duplicate + counts.superseded + counts.rejected
    if total != counts.received:
        return [
            f"{counts.dataset}: received {counts.received} but accepted "
            f"{counts.accepted} + duplicate {counts.duplicate} + superseded "
            f"{counts.superseded} + rejected {counts.rejected} = {total}"
        ]
    return []


def is_warning_row(dataset: str, row: Mapping[str, Any]) -> bool:
    """Accepted rows with a business exception or reference warning."""
    if dataset == "documents" and row.get("owner_flag") != VALID:
        return True
    return bool(row.get(WARNING_COLUMN))


# ---------------------------------------------------------------------------
# Reference run (local tests and the Databricks parity check)
# ---------------------------------------------------------------------------


@dataclass
class SilverResult:
    tables: dict[str, list[dict[str, Any]]]
    quarantine: list[dict[str, Any]]
    accounting: dict[str, Accounting]
    outcomes: dict[str, list[Outcome]]


def quarantine_row(
    dataset: str, outcome: Outcome, run_id: str, run_utc: datetime
) -> dict[str, Any]:
    row = outcome.prepared
    return {
        "run_id": run_id,
        **row.lineage,
        "dataset": dataset,
        "key_field": DATASETS[dataset].key[0],
        "business_key": row.key_text,
        "reason_codes": sorted(set(outcome.reasons)),
        "payload_format": row.payload_format,
        "original_payload": row.payload,
        "quarantined_utc": run_utc,
    }


def quarantine_key(row: Mapping[str, Any]) -> tuple:
    return tuple(row[name] for name in QUARANTINE_KEY)


def run_reference(
    inputs: Mapping[str, Sequence[Mapping[str, Any]]],
    existing: Mapping[str, Sequence[Mapping[str, Any]]],
    existing_quarantine: Sequence[Mapping[str, Any]],
    datasets: Sequence[str],
    run_id: str,
    run_utc: datetime,
) -> SilverResult:
    """The whole Silver step in plain Python, for one batch.

    ``inputs`` are the batch's Bronze rows as dicts with Bronze column names;
    ``existing`` is the namespace's current Silver state.
    """
    states: dict[str, list[dict[str, Any]]] = {}
    outcomes: dict[str, list[Outcome]] = {}
    for dataset in datasets:
        prepared = [prepare_row(dataset, row) for row in inputs.get(dataset, [])]
        outcomes[dataset], states[dataset] = resolve(
            dataset, prepared, existing.get(dataset, [])
        )
    derive(states)

    tables: dict[str, list[dict[str, Any]]] = {}
    accounting: dict[str, Accounting] = {}
    known_quarantine = {quarantine_key(row) for row in existing_quarantine}
    quarantine = [dict(row) for row in existing_quarantine]
    for dataset in datasets:
        spec = DATASETS[dataset]
        before = {_key(spec, row): row for row in existing.get(dataset, [])}
        columns = [name for name, _ in silver_columns(dataset)]
        inserted = updated = 0
        final = []
        for row in states[dataset]:
            old = before.get(_key(spec, row))
            if old is None:
                inserted += 1
                row[RUN_ID_COLUMN] = run_id
            elif any(old[c] != row[c] for c in columns if c != RUN_ID_COLUMN):
                updated += 1
                row[RUN_ID_COLUMN] = run_id
            else:
                row[RUN_ID_COLUMN] = old[RUN_ID_COLUMN]
            final.append({name: row[name] for name in columns})
        final.sort(key=lambda row: _key(spec, row))
        tables[dataset] = final

        state_by_key = {_key(spec, row): row for row in final}
        counts = Counter(outcome.category for outcome in outcomes[dataset])
        new_quarantine = 0
        warnings = 0
        for outcome in outcomes[dataset]:
            if outcome.category == REJECTED:
                entry = quarantine_row(dataset, outcome, run_id, run_utc)
                if quarantine_key(entry) not in known_quarantine:
                    known_quarantine.add(quarantine_key(entry))
                    quarantine.append(entry)
                    new_quarantine += 1
            elif outcome.category == ACCEPTED:
                row = state_by_key[_key(spec, outcome.prepared.values)]
                warnings += is_warning_row(dataset, row)
        accounting[dataset] = Accounting(
            dataset=dataset,
            received=len(outcomes[dataset]),
            accepted=counts[ACCEPTED],
            duplicate=counts[DUPLICATE],
            superseded=counts[SUPERSEDED],
            rejected=counts[REJECTED],
            warning_rows=warnings,
            inserted=inserted,
            updated=updated,
            unchanged=len(final) - inserted - updated,
            quarantine_inserted=new_quarantine,
        )
    check_state(tables)
    quarantine.sort(key=quarantine_key)
    return SilverResult(tables, quarantine, accounting, outcomes)


def state_problems(dataset: str, rows: Sequence[Mapping[str, Any]]) -> list[str]:
    """Keys that are not unique in a current Silver state."""
    spec = DATASETS[dataset]
    problems = []
    keys = Counter(_key(spec, row) for row in rows)
    if duplicated := [k for k, n in keys.items() if n > 1]:
        problems.append(f"{dataset}: duplicate keys {duplicated[:3]}")
    if spec.unique:
        fields, reason = spec.unique
        values = Counter(tuple(row[name] for name in fields) for row in rows)
        if clashes := [v for v, n in values.items() if n > 1]:
            problems.append(f"{dataset}: {reason} for {clashes[:3]}")
    return problems


def check_state(tables: Mapping[str, Sequence[Mapping[str, Any]]]) -> None:
    problems = [p for name, rows in tables.items() for p in state_problems(name, rows)]
    if problems:
        raise SilverError("Silver state would break uniqueness: " + "; ".join(problems))


# ---------------------------------------------------------------------------
# Comparing the two engines
# ---------------------------------------------------------------------------


def canonical_rows(
    rows: Iterable[Mapping[str, Any]], columns: Sequence[str]
) -> list[str]:
    """Sorted canonical JSON strings of rows, for an order-free comparison."""
    return sorted(
        json.dumps({c: jsonable(row[c]) for c in columns}, sort_keys=True)
        for row in rows
    )


def compare_results(
    expected: SilverResult,
    tables: Mapping[str, list[dict[str, Any]]],
    quarantine: list[dict[str, Any]],
    accounting: Mapping[str, Mapping[str, Any]],
) -> list[str]:
    """Differences between the reference result and the Spark result.

    Spark rows arrive as parsed JSON (see silver_spark.rows_as_json), so both
    sides are compared through ``jsonable``. ``silver_run_id`` and quarantine
    timestamps are run-specific and compared only through the counts.
    """
    problems = []
    for dataset, rows in expected.tables.items():
        columns = [n for n, _ in silver_columns(dataset) if n != RUN_ID_COLUMN]
        if canonical_rows(rows, columns) != canonical_rows(tables[dataset], columns):
            problems.append(f"{dataset}: Silver rows differ")
        want = expected.accounting[dataset].as_row()
        got = dict(accounting[dataset])
        if want != got:
            problems.append(f"{dataset}: accounting {got} != {want}")
    columns = [
        n for n, _ in QUARANTINE_COLUMNS if n not in {"run_id", "quarantined_utc"}
    ]
    if canonical_rows(map(_parsed_payload, expected.quarantine), columns) != (
        canonical_rows(map(_parsed_payload, quarantine), columns)
    ):
        problems.append("quarantine rows differ")
    return problems


def _parsed_payload(row: Mapping[str, Any]) -> dict[str, Any]:
    """CSV and Parquet payloads are JSON text written by two serializers
    (Python json and Spark to_json); compare their content, not their bytes.
    JSON Lines payloads are the original line and must match exactly."""
    if row["payload_format"] == PAYLOAD_FORMATS[bs.JSONL]:
        return dict(row)
    return {**row, "original_payload": json.loads(row["original_payload"])}


# ---------------------------------------------------------------------------
# Preflight (decisions only; the Spark store supplies the facts)
# ---------------------------------------------------------------------------


class SilverStore(Protocol):
    """What preflight needs from storage. Spark implements it in Databricks."""

    def table_problems(self, name: str, expected: list[tuple[str, str]]) -> list[str]:
        """Problems of an existing table; [MISSING_TABLE] when it does not exist."""
        ...

    def saved_deliveries(self, batch_id: str) -> list[dict[str, Any]]: ...

    def bronze_stats(self, dataset: str, batch_id: str, source_file: str):
        """bronze_support.RowStats of one batch and file."""
        ...

    def run_events(self) -> list[dict[str, Any]]:
        """Run-log rows of this Silver namespace (silver_runs)."""
        ...


MISSING_TABLE = "missing"


@dataclass
class SilverPreflight:
    checks: list[bs.Check] = field(default_factory=list)
    batch: dict[str, Any] = field(default_factory=dict)  # profile, variant, ...
    counts: dict[str, int] = field(default_factory=dict)  # expected Bronze rows
    new_tables: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return bool(self.checks) and all(c.status != FAIL for c in self.checks)

    def add(self, name: str, status: str, detail: str = "", dataset: str = "-") -> bool:
        self.checks.append(bs.Check(name, status, detail, dataset))
        return status == PASS

    def failures(self) -> list[bs.Check]:
        return [c for c in self.checks if c.status == FAIL]

    def rows(self) -> list[dict[str, str]]:
        return [c.as_row() for c in self.checks]


BATCH_FIELDS = ("profile", "mode", "variant", "extraction_run_id", "as_of_utc")


def check_deliveries(
    report: SilverPreflight,
    params: SilverParameters,
    saved: Sequence[Mapping[str, Any]],
    stats: Callable[[str, str], bs.RowStats],
) -> None:
    """Every dataset of the mode must be a completed, consistent Bronze delivery.

    - All delivery events of the batch share one profile, mode, variant,
      extraction run and as-of time, and the profile matches the widget.
    - Each dataset of the mode has exactly one fingerprint and a COMPLETED
      event whose loaded count equals the manifest count.
    - The Bronze rows of that batch and file match the count, and positions
      run from 1 to the count without gaps or repeats.
    - A delivery for a dataset outside the mode is inconsistent.
    """
    if not saved:
        report.add(
            "bronze.deliveries",
            FAIL,
            f"no Bronze deliveries for batch {params.batch_id}; run 01_bronze first",
        )
        return
    identity = {name: {e.get(name) for e in saved} for name in BATCH_FIELDS}
    if any(len(values) != 1 for values in identity.values()):
        mixed = [name for name, values in identity.items() if len(values) != 1]
        report.add("bronze.batch_identity", FAIL, "mixed " + ", ".join(mixed))
        return
    batch = {name: next(iter(values)) for name, values in identity.items()}
    if batch["profile"] != params.profile or batch["mode"] != params.mode:
        report.add(
            "bronze.batch_identity",
            FAIL,
            f"batch {params.batch_id} was delivered as profile {batch['profile']} "
            f"({batch['mode']} mode), but profile {params.profile} was requested",
        )
        return
    report.add(
        "bronze.batch_identity",
        PASS,
        f"profile {batch['profile']}, variant {batch['variant']}, mode {batch['mode']}",
    )
    report.batch = batch

    by_dataset: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for event in saved:
        by_dataset[event["dataset"]].append(event)
    for dataset in sorted(set(by_dataset) - set(params.datasets)):
        report.add(
            "bronze.delivery", FAIL, "delivered outside this profile's mode", dataset
        )
    for dataset in DATASET_ORDER:
        if dataset not in params.datasets:
            report.add(
                "bronze.delivery", SKIPPED, f"not part of {params.mode} mode", dataset
            )
            continue
        events = by_dataset.get(dataset, [])
        fingerprints = {
            tuple(e.get(name) for name in bs.FINGERPRINT_FIELDS) for e in events
        }
        completed = [e for e in events if e.get("status") == bs.COMPLETED]
        if not events:
            report.add("bronze.delivery", FAIL, "no delivery recorded", dataset)
            continue
        if len(fingerprints) != 1:
            report.add(
                "bronze.delivery", FAIL, "conflicting delivery fingerprints", dataset
            )
            continue
        if not completed:
            report.add(
                "bronze.delivery",
                FAIL,
                "delivery started but never completed; rerun 01_bronze",
                dataset,
            )
            continue
        expected = completed[0]["manifest_row_count"]
        loaded = {e.get("loaded_row_count") for e in completed}
        if loaded != {expected}:
            report.add(
                "bronze.delivery",
                FAIL,
                f"completed count {sorted(loaded)} != manifest {expected}",
                dataset,
            )
            continue
        source_file = completed[0]["source_file"]
        problems = bs.batch_row_problems(stats(dataset, source_file), expected)
        if problems:
            report.add("bronze.rows", FAIL, "; ".join(problems), dataset)
            continue
        report.counts[dataset] = expected
        report.add(
            "bronze.rows", PASS, f"{expected} rows of {source_file} verified", dataset
        )


def check_namespace_binding(
    report: SilverPreflight, params: SilverParameters, events: Sequence[Mapping]
) -> None:
    """A Silver namespace holds one scenario (profile and variant) only."""
    if any(e.get("run_id") == params.run_id for e in events):
        report.add("silver.run_id", FAIL, f"run_id {params.run_id} was already used")
    else:
        report.add("silver.run_id", PASS, params.run_id)
    scenarios = {(e.get("profile"), e.get("variant")) for e in events}
    wanted = (report.batch["profile"], report.batch["variant"])
    others = sorted(str(s) for s in scenarios - {wanted})
    if others:
        report.add(
            "silver.namespace",
            FAIL,
            f"{params.namespace} already holds {', '.join(others)}; use another "
            "silver schema (or table_prefix) for this scenario",
        )
    elif scenarios:
        report.add(
            "silver.namespace",
            PASS,
            f"{params.namespace} holds {wanted[0]}/{wanted[1]} (earlier runs)",
        )
    else:
        report.add(
            "silver.namespace", PASS, f"{params.namespace} is new for {wanted[0]}"
        )


def run_preflight(
    raw: Mapping[str, str],
    spark_available: bool,
    session_time_zone: str | None,
    new_run_id: Callable[[], str],
    namespace_checks: Callable[[SilverParameters], list[bs.Check]],
    store_factory: Callable[[SilverParameters], SilverStore],
) -> tuple[SilverParameters | None, SilverPreflight]:
    """Every check 02_silver runs before it transforms or writes anything."""
    report = SilverPreflight()
    if not report.add(
        "spark.session",
        PASS if spark_available else FAIL,
        "existing notebook session" if spark_available else "no spark session",
    ):
        report.add("remaining.checks", SKIPPED, "spark session unavailable")
        return None, report
    report.add(
        "spark.time_zone",
        PASS if session_time_zone == UTC_ZONE else FAIL,
        f"spark.sql.session.timeZone is {session_time_zone}",
    )

    params, errors = parse_parameters(raw, new_run_id)
    for error in errors:
        report.add("parameters", FAIL, error)
    if params is None:
        report.add("remaining.checks", SKIPPED, "parameters invalid")
        return None, report
    report.add(
        "parameters",
        PASS,
        f"catalog {params.catalog}, schemas {params.schemas}, profile "
        f"{params.profile}, batch {params.batch_id}, run {params.run_id}",
    )

    environment = namespace_checks(params)
    report.checks.extend(environment)
    if any(check.status == FAIL for check in environment) or not report.ok:
        report.add("remaining.checks", SKIPPED, "namespace unavailable")
        return params, report

    store = store_factory(params)
    inputs_ok = True
    for dataset in (*params.datasets, None):
        name = dataset or bs.DELIVERY_TABLE
        problems = store.table_problems(
            params.bronze_table(dataset) if dataset else params.delivery_table,
            bs.expected_columns(dataset),
        )
        if problems == [MISSING_TABLE]:
            problems = ["table not found; run 01_bronze for this batch first"]
        if problems:
            inputs_ok = False
            report.add("bronze.table", FAIL, "; ".join(problems), name)
        else:
            report.add("bronze.table", PASS, "Delta table with expected columns", name)
    if not inputs_ok:
        report.add("remaining.checks", SKIPPED, "Bronze tables unavailable")
        return params, report

    check_deliveries(
        report,
        params,
        store.saved_deliveries(params.batch_id),
        lambda dataset, source_file: store.bronze_stats(
            dataset, params.batch_id, source_file
        ),
    )
    if not report.ok:
        report.add("remaining.checks", SKIPPED, "Bronze delivery not ready")
        return params, report

    targets = [
        (name, params.silver_table(name))
        for name in (*params.datasets, QUARANTINE_TABLE)
    ] + [(RUN_TABLE, params.run_table)]
    for name, table in targets:
        problems = store.table_problems(table, expected_table_columns(name))
        if problems == [MISSING_TABLE]:
            report.new_tables.append(name)
            report.add("silver.table", PASS, f"{table} will be created", name)
        elif problems:
            report.add("silver.table", FAIL, "; ".join(problems), name)
        else:
            report.add("silver.table", PASS, f"{table} is compatible", name)
    if not report.ok:
        return params, report

    check_namespace_binding(report, params, store.run_events())
    return params, report


def run_event(
    params: SilverParameters,
    batch: Mapping[str, Any],
    dataset: str,
    status: str,
    event_utc: datetime,
    counts: Accounting | None = None,
    detail: str = "",
) -> dict[str, Any]:
    """One row of the audit run log (silver_runs)."""
    values = counts.as_row() if counts else {}
    return {
        "run_id": params.run_id,
        "batch_id": params.batch_id,
        "profile": batch["profile"],
        "variant": batch["variant"],
        "mode": batch["mode"],
        "silver_namespace": params.namespace,
        "dataset": dataset,
        "status": status,
        **{
            name: values.get(name)
            for name, _ in RUN_COLUMNS
            if name in Accounting.__dataclass_fields__ and name != "dataset"
        },
        "detail": detail[:500],
        "event_utc": event_utc,
    }


# ---------------------------------------------------------------------------
# Synthetic probe batch for the Databricks parity check
# ---------------------------------------------------------------------------
# Small, made-up rows (IDs start with P) that exercise each rule once. They
# are not fixture answers and never reach a Silver table.

PROBE_BATCH = "probe-batch"
_T = "2026-01-01T00:00:00.000000Z"
_T2 = "2026-02-01T00:00:00.000000Z"


def _ts(text: str) -> datetime:
    parsed = _parse_timestamp(text)
    assert parsed is not None
    return parsed


def synthetic_bronze_rows(
    dataset: str,
    rows: Sequence[Mapping[str, Any]],
    batch_id: str = PROBE_BATCH,
) -> list[dict[str, Any]]:
    """Bronze-shaped rows built from plain values, as 01_bronze would store them.

    JSON Lines values are stored as Bronze text (``bronze_support.json_text``)
    with the original line in ``_raw_payload``; ``_json`` overrides raw JSON
    values (for example a numeric legal_hold).
    """
    spec = bs.DATASETS[dataset]
    result = []
    for position, values in enumerate(rows, start=1):
        row = {name: values.get(name) for name in spec.fields}
        if spec.file_format == bs.JSONL:
            raw = {name: values.get(name) for name in spec.fields}
            raw.update(values.get("_json", {}))
            row = {name: bs.json_text(raw.get(name)) for name in spec.fields}
            row[bs.RAW_PAYLOAD_COLUMN] = json.dumps(raw, separators=(",", ":"))
        row.update(
            {
                bs.BATCH_ID_COLUMN: batch_id,
                bs.SOURCE_SYSTEM_COLUMN: spec.source_system,
                bs.SOURCE_FILE_COLUMN: spec.file_name,
                bs.POSITION_COLUMN: position,
                bs.INGESTION_TIMESTAMP_COLUMN: _ts(_T2),
            }
        )
        result.append(row)
    return result


def _dep(i: str, **kw: Any) -> dict[str, Any]:
    base = {
        "department_id": i,
        "department_name": "Claims",
        "business_unit": "General",
        "department_head_id": "PE1",
        "location": "Pune",
        "department_status": "ACTIVE",
        "created_date": "2020-01-01",
        "last_updated": _T,
    }
    return {**base, **kw}


def _emp(i: str, **kw: Any) -> dict[str, Any]:
    base = {
        "employee_id": i,
        "employee_name": "Probe Person",
        "department_id": "PD1",
        "designation": "Analyst",
        "location": "Pune",
        "joining_date": "2020-01-01",
        "employment_status": "ACTIVE",
        "exit_date": "",
        "last_updated": _T,
    }
    return {**base, **kw}


def _doc(i: str, **kw: Any) -> dict[str, Any]:
    base = {
        "document_id": i,
        "document_name": "Probe document",
        "document_type": "POLICY",
        "department_id": "PD1",
        "owner_id": "PE1",
        "created_date": _ts(_T),
        "updated_date": _ts(_T),
        "expiry_date": None,
        "document_status": "ACTIVE",
        "current_version": 1,
        "file_format": "PDF",
        "file_size_kb": 10,
    }
    return {**base, **kw}


def _ver(i: str, doc: str, number: int, **kw: Any) -> dict[str, Any]:
    base = {
        "version_id": i,
        "document_id": doc,
        "version_number": number,
        "modified_by": "PE1",
        "modified_date": _ts(_T),
        "file_size_kb": 10,
        "change_description": None,
    }
    return {**base, **kw}


def _rec(i: str, doc: str, **kw: Any) -> dict[str, Any]:
    base = {
        "record_id": i,
        "document_id": doc,
        "retention_years": 5,
        "classification": "INTERNAL",
        "archive_status": "ACTIVE",
        "legal_hold": False,
        "retention_start_date": "2026-01-01",
        "retention_end_date": "2031-01-01",
        "last_updated": _T,
    }
    return {**base, **kw}


def _act(i: str, **kw: Any) -> dict[str, Any]:
    base = {
        "activity_id": i,
        "document_id": "PDOC1",
        "workflow_id": "PWF1",
        "version_number": 1,
        "activity_type": "SUBMITTED",
        "performed_by": "PE1",
        "activity_timestamp": _T,
        "details": {
            "previous_status": "DRAFT",
            "new_status": "PENDING",
            "comments": "Probe",
        },
    }
    return {**base, **kw}


PROBE_INPUTS: dict[str, list[dict[str, Any]]] = {
    "departments": synthetic_bronze_rows(
        "departments",
        [
            _dep("PD1", department_name="  Human   Resources "),
            _dep("PD2", department_status="active", department_head_id="PX9"),
            _dep("PD3", department_status="CLOSED"),
            _dep("PD1", department_name="  Human   Resources "),  # exact duplicate
            _dep("PD4", last_updated=_T, location="A"),  # conflicting tie
            _dep("PD4", last_updated=_T, location="B"),
            _dep("PD5", last_updated="2025-01-01T00:00:00Z"),  # superseded
            _dep("PD5", last_updated=_T2, department_head_id=""),
        ],
    ),
    "employees": synthetic_bronze_rows(
        "employees",
        [
            _emp(" PE1 "),
            _emp("PE2", employment_status="Resigned", exit_date="2025-06-30"),
            _emp("PE3", employment_status="TERMINATED", exit_date="2019-01-01"),
            _emp("PE4", department_id="PD9", joining_date="2021-02-29"),
            _emp("PE5", department_id="PD9"),
            _emp("", employee_name="No ID"),
            _emp("PE6", last_updated="2026-01-01T05:30:00+05:30"),
        ],
    ),
    "documents": synthetic_bronze_rows(
        "documents",
        [
            _doc("PDOC1"),
            _doc("PDOC2", owner_id="PE2"),
            _doc("PDOC3", owner_id=None, document_status=" archived "),
            _doc("PDOC4", owner_id="PE404", department_id="PD9"),
            _doc("PDOC5", current_version=0, file_size_kb=-1),
            _doc(
                "PDOC6",
                expiry_date=date(2025, 12, 31),
                created_date=_ts(_T),
            ),
            _doc("PDOC7", document_status="RETIRED"),
            _doc("0001"),
        ],
    ),
    "document_versions": synthetic_bronze_rows(
        "document_versions",
        [
            _ver("PV1", "PDOC1", 1),
            _ver("PV2", "PDOC1", 3),  # gap: version 2 is missing
            _ver("PV3", "PDOC9", 1, modified_by="PE404"),
            _ver("PV4", "PDOC2", 1),
            _ver("PV5", "PDOC2", 1),  # same document and number as PV4
            _ver("PV6", "PDOC3", 0),
            _ver("PV7", "PDOC3", 1, file_size_kb=-5),
            _ver("PV1", "PDOC1", 1),  # exact duplicate of PV1
        ],
    ),
    "records": synthetic_bronze_rows(
        "records",
        [
            _rec("PR1", "PDOC1", legal_hold=" YES "),
            _rec("PR2", "PDOC2", _json={"legal_hold": 0}),
            _rec("PR3", "PDOC3", legal_hold="maybe"),
            _rec("PR4", "PDOC4", retention_end_date="2027-02-30"),
            _rec("PR5", "PDOC5", retention_end_date="2020-01-01"),
            _rec("PR6", "PDOC6", retention_years=0),
            _rec("PR7", "PDOC404", archive_status=" archived "),  # orphan kept
            _rec("PR8", "PDOC8"),  # PR8 and PR10 register the same document
            _rec("PR9", "PDOC7", retention_years="seven"),
            _rec("PR10", "PDOC8"),
        ],
    ),
    "document_activities": synthetic_bronze_rows(
        "document_activities",
        [
            _act("PA1"),
            _act("PA1"),  # exact duplicate event
            _act("PA2", workflow_id=None, details=None),
            _act("PA3", version_number=2, performed_by="PE404"),
            _act("PA4", details="not an object"),
            _act("PA5", activity_timestamp="2026-13-01T00:00:00Z"),
            _act("PA6", document_id="PDOC404"),
            _act("PA7", details={"new_status": " approved ", "extra": 1}),
            _act("PA8", activity_type="APPROVED"),
            _act("PA8", activity_type="REJECTED"),  # conflicting same ID
        ],
    ),
}
