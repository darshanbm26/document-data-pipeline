"""Determinism, configurable seed and date, chunking and safe output handling."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from data_generator import faults, generator
from data_generator.generator import OutputExistsError, generate
from data_generator.profiles import DEFAULT_REFERENCE_DATE, PROFILES, Profile
from data_generator.validation import FixtureValidationError
from tests.unit.fixture_reader import read_variant

# A scale-shaped profile with reduced volumes (same ratios as small and scale).
REDUCED = Profile(
    "reduced",
    {
        "departments": 5,
        "employees": 40,
        "documents": 120,
        "document_versions": 300,
        "records": 120,
        "document_activities": 600,
    },
)


def checksums(result: generator.GenerationResult) -> dict[str, str]:
    return {entry["path"]: entry["sha256"] for entry in result.summary["files"]}


def test_small_profile_is_identical_across_runs(
    tmp_path: Path, small_dir: Path
) -> None:
    again = generate(
        PROFILES["small"], tmp_path, 42, DEFAULT_REFERENCE_DATE, inject=True
    )
    first = (small_dir / "generation_summary.json").read_bytes()
    second = (again.output_dir / "generation_summary.json").read_bytes()
    assert first == second  # includes every file's SHA-256


@pytest.mark.parametrize("chunk_size", [1, 7, 119, 120, 1000])
def test_output_does_not_depend_on_chunk_size(tmp_path: Path, chunk_size: int) -> None:
    baseline = generate(REDUCED, tmp_path / "base", 42, DEFAULT_REFERENCE_DATE, 50)
    chunked = generate(
        REDUCED, tmp_path / "chunked", 42, DEFAULT_REFERENCE_DATE, chunk_size
    )
    assert checksums(chunked) == checksums(baseline)


def test_chunk_boundaries_keep_exact_counts_and_links(tmp_path: Path) -> None:
    # 120 documents in chunks of 7: the last chunk is partial.
    result = generate(REDUCED, tmp_path, 42, DEFAULT_REFERENCE_DATE, chunk_size=7)
    data = read_variant(result.output_dir, "clean")
    for dataset, count in REDUCED.counts.items():
        assert len(data[dataset]) == count
    document_ids = {d["document_id"] for d in data["documents"]}
    assert {v["document_id"] for v in data["document_versions"]} == document_ids


def test_different_seed_changes_output(tmp_path: Path) -> None:
    first = generate(REDUCED, tmp_path / "a", 42, DEFAULT_REFERENCE_DATE)
    second = generate(REDUCED, tmp_path / "b", 43, DEFAULT_REFERENCE_DATE)
    assert checksums(first) != checksums(second)
    assert first.summary["expected_counts"] == second.summary["expected_counts"]


def test_reference_date_is_configurable(tmp_path: Path) -> None:
    result = generate(REDUCED, tmp_path, 42, date(2025, 6, 30), inject=True)
    assert result.summary["reference_date"] == "2025-06-30"
    data = read_variant(result.output_dir, "clean")
    assert max(a["activity_timestamp"] for a in data["document_activities"]) < (
        "2025-06-30"
    )
    assert max(d["created_date"] for d in data["documents"]) < "2025-06-30"


def test_existing_profile_folder_is_never_overwritten(tmp_path: Path) -> None:
    generate(REDUCED, tmp_path, 42, DEFAULT_REFERENCE_DATE)
    before = checksums_on_disk(tmp_path / "reduced")
    with pytest.raises(OutputExistsError):
        generate(REDUCED, tmp_path, 7, DEFAULT_REFERENCE_DATE)
    assert checksums_on_disk(tmp_path / "reduced") == before


def checksums_on_disk(folder: Path) -> dict[str, bytes]:
    return {
        p.relative_to(folder).as_posix(): p.read_bytes() for p in folder.rglob("*.*")
    }


def test_failed_generation_leaves_no_partial_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*args: object, **kwargs: object) -> None:
        raise faults.FaultSelectionError("simulated failure")

    monkeypatch.setattr(faults, "select_targets", fail)
    with pytest.raises(faults.FaultSelectionError):
        generate(REDUCED, tmp_path, 42, DEFAULT_REFERENCE_DATE, inject=True)
    assert list(tmp_path.iterdir()) == []


def test_validation_failure_stops_generation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = generator.rms.generate_record

    def broken_record(*args: object, **kwargs: object) -> dict:
        record = original(*args, **kwargs)
        return {**record, "retention_years": 0}

    monkeypatch.setattr(generator.rms, "generate_record", broken_record)
    with pytest.raises(FixtureValidationError, match="retention years"):
        generate(REDUCED, tmp_path, 42, DEFAULT_REFERENCE_DATE, inject=True)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"records": 119}, "records must equal documents"),
        ({"document_versions": 100}, "at least documents"),
        ({"document_activities": 200}, "document_activities must be at least"),
    ],
)
def test_inconsistent_profile_volumes_are_rejected(
    tmp_path: Path, change: dict[str, int], message: str
) -> None:
    profile = Profile("broken", {**REDUCED.counts, **change})
    with pytest.raises(ValueError, match=message):
        generate(profile, tmp_path, 42, DEFAULT_REFERENCE_DATE)


def test_chunk_size_must_be_positive(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="chunk_size"):
        generate(REDUCED, tmp_path, 42, DEFAULT_REFERENCE_DATE, chunk_size=0)


def test_scale_profile_defines_the_architecture_volumes() -> None:
    # The full scale profile is not generated in the unit tests.
    assert PROFILES["scale"].counts == {
        "departments": 50,
        "employees": 5_000,
        "documents": 100_000,
        "document_versions": 250_000,
        "records": 100_000,
        "document_activities": 500_000,
    }
    assert sum(PROFILES["scale"].counts.values()) == 955_050
