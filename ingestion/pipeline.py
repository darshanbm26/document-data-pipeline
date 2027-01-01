"""Extraction orchestration: demo (three inputs) and full (six inputs) batches.

Sources per dataset (architecture sections 2, 3 and 15):

| Dataset             | Source and access                | Batch file                |
|---------------------|----------------------------------|---------------------------|
| departments         | EMS CSV drop, copied unchanged   | departments.csv           |
| employees           | EMS CSV drop, copied unchanged   | employees.csv             |
| documents           | DMS MySQL, read-only SELECT      | documents.parquet         |
| document_versions   | DMS MySQL, same snapshot (full)  | document_versions.parquet |
| records             | RMS REST API, all pages (full)   | records.jsonl             |
| document_activities | WMS JSON Lines drop (full)       | document_activities.jsonl |

The EMS and WMS drops are read from ``<source_dir>/<profile>/<variant>/``.
DMS and RMS come only from the running MySQL database and API; generated DMS
or RMS files are never used in their place.

Source-profile verification is deterministic and happens before any source
is read (see :func:`verify_source_identity`):

* EMS and WMS: the drop folder is ``<profile>/<variant>/``.
* DMS: ``MYSQL_DATABASE`` must be the database bound to the profile in
  ``PROFILE_DATABASES``; after connecting, the server must confirm it.
* RMS: ``/health`` must report exactly the requested profile and variant.

So the four demo documents in MySQL can never be published with small-profile
EMS, RMS and WMS data. Cross-source key overlap is then measured and reported
for information only: it never blocks a batch, because legitimate source
faults (orphans, missing registrations) lower the overlap by design.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from config.settings import MySQLSettings
from ingestion.batch import (
    ExtractionError,
    FileEntry,
    StagedBatch,
    build_manifest,
    default_batch_id,
    file_entry,
    new_run_id,
    utc_now,
    validate_batch_id,
    write_manifest,
)
from ingestion.contracts import (
    DATASETS,
    DEMO_MODE,
    DEMO_VARIANTS,
    FULL_MODE,
    MODE_DATASETS,
    PROFILE_DATABASES,
    SOURCE_DROP_PATHS,
    VARIANTS,
    mode_for_profile,
)
from ingestion.dms import extract_dms
from ingestion.files import extract_csv, extract_jsonl
from ingestion.rms import DEFAULT_PAGE_SIZE, RecordsClient, extract_records
from ingestion.verify import VerificationResult, verify_batch_dir

logger = logging.getLogger(__name__)

DEFAULT_CHUNK_SIZE = 1000


@dataclass(frozen=True)
class ExtractionRequest:
    profile: str
    output_dir: Path
    source_dir: Path
    variant: str = "clean"
    batch_id: str | None = None
    chunk_size: int = DEFAULT_CHUNK_SIZE
    page_size: int = DEFAULT_PAGE_SIZE


@dataclass
class ExtractionResult:
    batch_id: str
    run_id: str
    mode: str
    batch_dir: Path
    manifest: dict[str, Any]
    verification: VerificationResult
    rms_pages: int = 0
    rms_retries: int = 0
    overlap: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class OverlapMeasure:
    """How many keys of one source are found in another. Informational only."""

    description: str
    matched: int
    total: int

    @property
    def ratio(self) -> float:
        return self.matched / self.total if self.total else 1.0

    def line(self) -> str:
        return f"{self.description}: {self.matched}/{self.total} ({self.ratio:.1%})"


def verify_source_identity(
    request: ExtractionRequest,
    mode: str,
    mysql_settings: MySQLSettings,
    records_client: RecordsClient | None,
) -> None:
    """Confirm every live source serves the requested profile and variant.

    Runs before staging or any source read. Raises ExtractionError on a
    mismatch; nothing here depends on the data's quality.
    """
    expected_database = PROFILE_DATABASES[request.profile]
    if mysql_settings.database != expected_database:
        raise ExtractionError(
            f"Profile {request.profile} is extracted only from MySQL database "
            f"{expected_database!r}; set MYSQL_DATABASE={expected_database}"
        )
    if mode == FULL_MODE:
        assert records_client is not None
        records_client.check_fixture(request.profile, request.variant)


def _validate_request(request: ExtractionRequest) -> str:
    mode = mode_for_profile(request.profile)
    variants = DEMO_VARIANTS if mode == DEMO_MODE else VARIANTS
    if request.variant not in variants:
        raise ValueError(
            f"Variant {request.variant!r} is not available for profile "
            f"{request.profile}; choose one of: {', '.join(variants)}"
        )
    if request.batch_id is not None:
        validate_batch_id(request.batch_id)
    if request.chunk_size < 1:
        raise ValueError("chunk_size must be at least 1")
    return mode


def _require_non_empty(dataset: str, rows: int) -> None:
    # An unexpectedly empty full snapshot must not be published (section 19).
    if rows == 0:
        raise ExtractionError(
            f"{dataset} returned no records; an empty snapshot is not published"
        )


def extract_batch(
    request: ExtractionRequest,
    *,
    mysql_settings: MySQLSettings,
    mysql_connect: Callable[..., Any],
    records_client: RecordsClient | None = None,
    clock: Callable[[], datetime] = utc_now,
) -> ExtractionResult:
    """Extract, verify and publish one batch. Nothing is published on failure."""
    mode = _validate_request(request)
    datasets = MODE_DATASETS[mode]
    if mode == FULL_MODE and records_client is None:
        raise ValueError("Full extraction needs an RMS records client")

    # Identity first: a wrong database or API fixture is a configuration
    # error, reported before any file, database or page is read.
    verify_source_identity(request, mode, mysql_settings, records_client)

    drop_dir = request.source_dir / request.profile / request.variant
    drop_files = {
        dataset: drop_dir / relative
        for dataset, relative in SOURCE_DROP_PATHS.items()
        if dataset in datasets
    }
    for dataset, path in drop_files.items():
        if not path.is_file():
            raise ExtractionError(
                f"Source file for {dataset} not found: {path.name} under "
                f"{request.profile}/{request.variant}/ in the source folder"
            )

    as_of = clock()
    run_id = new_run_id()
    batch_id = request.batch_id or default_batch_id(
        request.profile, request.variant, as_of
    )
    staged = StagedBatch(request.output_dir, batch_id, run_id)
    staging = staged.create()
    logger.info("Extracting %s batch %s (run %s)", mode, batch_id, run_id)
    try:
        entries: dict[str, FileEntry] = {}

        def add(dataset: str, path: Path, rows: int, sha256: str) -> None:
            _require_non_empty(dataset, rows)
            entries[dataset] = file_entry(dataset, path, rows, sha256)
            logger.info("  %s: %d records", dataset, rows)

        # EMS: departments and employees.
        ems = {}
        for dataset in ("departments", "employees"):
            target = staging / DATASETS[dataset].file_name
            ems[dataset] = extract_csv(
                dataset, drop_files[dataset], target, request.chunk_size
            )
            add(dataset, target, ems[dataset].row_count, ems[dataset].sha256)

        # DMS: documents (and versions in full mode) from one MySQL snapshot.
        dms_datasets = [d for d in ("documents", "document_versions") if d in datasets]
        dms = extract_dms(
            mysql_settings, mysql_connect, dms_datasets, staging, request.chunk_size
        )
        for dataset in dms_datasets:
            add(dataset, dms[dataset].path, dms[dataset].row_count, dms[dataset].sha256)

        documents = dms["documents"]
        department_ids = ems["departments"].keys["department_id"]
        employee_ids = ems["employees"].keys["employee_id"]
        checks = [
            OverlapMeasure(
                "DMS documents whose department_id is in EMS departments",
                sum(
                    n
                    for d, n in documents.department_ids.items()
                    if d in department_ids
                ),
                documents.row_count,
            ),
            OverlapMeasure(
                "DMS documents whose owner_id is in EMS employees",
                sum(n for e, n in documents.owner_ids.items() if e in employee_ids),
                sum(documents.owner_ids.values()),
            ),
        ]

        rms_pages = rms_retries = 0
        if mode == FULL_MODE:
            assert records_client is not None
            target = staging / DATASETS["records"].file_name
            records = extract_records(records_client, target, request.page_size)
            add("records", target, records.row_count, records.sha256)
            rms_pages, rms_retries = records.pages, records.retries

            target = staging / DATASETS["document_activities"].file_name
            activities = extract_jsonl(
                "document_activities", drop_files["document_activities"], target
            )
            add("document_activities", target, activities.row_count, activities.sha256)

            document_ids = documents.document_ids
            registered = set(records.document_ids)
            activity_documents = activities.keys["document_id"]
            checks += [
                OverlapMeasure(
                    "RMS records whose document_id is in DMS documents",
                    sum(1 for d in records.document_ids if d in document_ids),
                    records.row_count,
                ),
                OverlapMeasure(
                    "DMS documents with an RMS record",
                    len(document_ids & registered),
                    len(document_ids),
                ),
                OverlapMeasure(
                    "WMS activity documents that are in DMS documents",
                    len(activity_documents & document_ids),
                    len(activity_documents),
                ),
            ]
        # Reported, never enforced: quality faults legitimately reduce overlap.
        overlap = [check.line() for check in checks]

        manifest = build_manifest(
            profile=request.profile,
            mode=mode,
            variant=request.variant,
            batch_id=batch_id,
            run_id=run_id,
            as_of=as_of,
            entries=entries.values(),
        )
        write_manifest(staging, manifest)

        # Verify the staged files independently before anyone can see them.
        staged_check = verify_batch_dir(staging, batch_id)
        if not staged_check.ok:
            raise ExtractionError(
                "Staged batch failed verification: " + "; ".join(staged_check.errors)
            )
        batch_dir = staged.publish()
    except BaseException:
        staged.discard()
        raise

    verification = verify_batch_dir(batch_dir, batch_id)
    return ExtractionResult(
        batch_id=batch_id,
        run_id=run_id,
        mode=mode,
        batch_dir=batch_dir,
        manifest=manifest,
        verification=verification,
        rms_pages=rms_pages,
        rms_retries=rms_retries,
        overlap=overlap,
    )
