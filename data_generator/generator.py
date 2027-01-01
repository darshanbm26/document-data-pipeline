"""Generate one profile's fixtures into ``<output_root>/<profile>/``.

Order of work:

1. EMS: departments, then employees, then department heads; validated.
2. Profile-wide plans (NumPy): document statuses, version counts and
   activity counts, so that every total is exact.
3. Documents in chunks of ``chunk_size``. For each document its versions,
   record and activities are generated from the document's own random
   stream, validated, and appended to the clean files.
4. Optional faults: a faulty copy, test extracts and the expected-errors
   manifest, made only after the clean fixture passed validation.
5. ``generation_summary.json`` with row counts and SHA-256 checksums.

Everything is written to a temporary folder next to the target and renamed at
the end, so a failed run leaves no partial profile folder and an existing
folder is never overwritten.
"""

from __future__ import annotations

import logging
import shutil
import tempfile
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np

from data_generator import demo, dms, ems, faults, rms, wms
from data_generator.common import derive_seed, entity_rng, reference_datetime
from data_generator.profiles import DEFAULT_CHUNK_SIZE, Profile
from data_generator.validation import BundleValidator, validate_demo, validate_ems
from data_generator.writer import (
    CLEAN_DIR,
    DATASET_FILES,
    EXPECTED_DIR,
    FAULTY_DIR,
    FIXTURE_FORMAT_VERSION,
    SUMMARY_FILE,
    TEST_EXTRACTS_DIR,
    DatasetWriter,
    dataset_path,
    describe_files,
    write_dataset,
    write_json,
)

logger = logging.getLogger(__name__)

STREAMED_DATASETS = ("documents", "document_versions", "records", "document_activities")
PROGRESS_EVERY_CHUNKS = 10


class OutputExistsError(FileExistsError):
    """Raised instead of overwriting an existing profile folder."""


@dataclass(frozen=True)
class GenerationResult:
    output_dir: Path
    summary: dict[str, Any]


def check_profile(profile: Profile) -> None:
    counts = profile.counts
    if profile.is_demo:
        return
    if counts["records"] != counts["documents"]:
        raise ValueError("records must equal documents: one registration each")
    if counts["document_versions"] < counts["documents"]:
        raise ValueError("document_versions must be at least documents")


def generate(
    profile: Profile,
    output_root: Path,
    seed: int,
    reference_date: date,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    inject: bool = False,
) -> GenerationResult:
    if chunk_size < 1:
        raise ValueError("chunk_size must be at least 1")
    if inject and profile.is_demo:
        raise ValueError(
            "The demo fixture already contains its intended exceptions; "
            "fault injection applies to the small and scale profiles"
        )
    check_profile(profile)

    target = output_root / profile.name
    if target.exists():
        raise OutputExistsError(
            f"{target} already exists. Choose another --output-dir or remove the "
            "folder yourself after checking it; it is never overwritten."
        )
    output_root.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix=f".{profile.name}-", dir=output_root))
    try:
        if profile.is_demo:
            _generate_demo(work, reference_date)
        else:
            _generate_full(work, profile, seed, reference_date, chunk_size, inject)
        summary = {
            "fixture_format_version": FIXTURE_FORMAT_VERSION,
            "profile": profile.name,
            "seed": seed,
            "reference_date": reference_date.isoformat(),
            "datasets": list(profile.datasets),
            "expected_counts": {d: profile.counts[d] for d in profile.datasets},
            "faults_injected": inject,
            "note": "Generation summary only; not a T5 batch manifest.",
            "files": describe_files(work),
        }
        write_json(work / SUMMARY_FILE, summary)
        work.rename(target)
    except BaseException:
        # Only the temporary folder created by this run is removed.
        shutil.rmtree(work, ignore_errors=True)
        raise
    logger.info("Wrote %s", target)
    return GenerationResult(target, summary)


def _generate_demo(work: Path, reference_date: date) -> None:
    fixture = demo.build_demo_fixture(reference_date)
    validate_demo(fixture, reference_date)
    for dataset, rows in fixture.items():
        write_dataset(work / CLEAN_DIR, dataset, rows)
    write_json(
        work / EXPECTED_DIR / "demo_expected_results.json",
        demo.build_demo_expected_results(reference_date),
    )


def _generate_full(
    work: Path,
    profile: Profile,
    seed: int,
    reference_date: date,
    chunk_size: int,
    inject: bool,
) -> None:
    counts = profile.counts
    reference = reference_datetime(reference_date)
    clean = work / CLEAN_DIR

    departments, employees = ems.generate_ems(
        counts["departments"], counts["employees"], seed, reference_date
    )
    validate_ems(departments, employees, reference_date, counts)
    write_dataset(clean, "departments", departments)
    write_dataset(clean, "employees", employees)
    ems_index = ems.EmsIndex.build(departments, employees)

    plan_rng = np.random.default_rng(derive_seed(seed, "plan"))
    document_plan = dms.plan_documents(
        counts["documents"], counts["document_versions"], plan_rng
    )
    activity_plan = wms.plan_activities(
        document_plan, counts["document_activities"], plan_rng
    )

    validator = BundleValidator(ems_index, reference)
    writers = {
        dataset: DatasetWriter(dataset_path(clean, dataset), DATASET_FILES[dataset][2])
        for dataset in STREAMED_DATASETS
    }
    try:
        total = counts["documents"]
        for chunk_number, start in enumerate(range(0, total, chunk_size), start=1):
            chunk: dict[str, list[dict[str, Any]]] = {d: [] for d in STREAMED_DATASETS}
            for index in range(start, min(start + chunk_size, total)):
                rng = entity_rng(seed, "document", index)
                document, versions = dms.generate_document(
                    index, document_plan, rng, ems_index, reference
                )
                activities = wms.generate_activities(
                    index, document, versions, activity_plan, rng, ems_index, reference
                )
                workflow_time = wms.last_workflow_time(activities)
                if workflow_time is not None:
                    # Submissions and decisions change the document's status.
                    document["updated_date"] = max(
                        document["updated_date"], workflow_time
                    )
                record = rms.generate_record(index, document, rng, reference)
                validator.validate(document, versions, record, activities)
                chunk["documents"].append(document)
                chunk["document_versions"].extend(versions)
                chunk["records"].append(record)
                chunk["document_activities"].extend(activities)
            for dataset, rows in chunk.items():
                writers[dataset].write_rows(rows)
            if chunk_number % PROGRESS_EVERY_CHUNKS == 0:
                logger.info(
                    "Generated %d of %d documents",
                    min(start + chunk_size, total),
                    total,
                )
    finally:
        for writer in writers.values():
            writer.close()
    validator.finish(counts)
    logger.info("Clean %s fixture validated", profile.name)

    if inject:
        targets = faults.select_targets(document_plan, activity_plan, employees)
        entries = faults.inject_faults(
            clean, work / FAULTY_DIR, work / TEST_EXTRACTS_DIR, targets, reference_date
        )
        write_json(
            work / EXPECTED_DIR / "expected_errors.json",
            {
                "profile": profile.name,
                "seed": seed,
                "reference_date": reference_date.isoformat(),
                "clean_dir": CLEAN_DIR,
                "faulty_dir": FAULTY_DIR,
                "test_extracts_dir": TEST_EXTRACTS_DIR,
                "expected_row_counts": faults.expected_row_counts(counts),
                "faults": entries,
            },
        )
        logger.info("Injected %d faults", len(entries))
