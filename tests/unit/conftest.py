"""Shared fixtures for the data generator tests.

Generated files go to pytest temporary folders, never to data/generated/.
The small profile is generated once per test session to keep the suite fast.
Nothing here connects to MySQL or reads .env.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from data_generator.generator import generate
from data_generator.profiles import DEFAULT_REFERENCE_DATE, DEFAULT_SEED, PROFILES
from tests.unit.fixture_reader import read_variant


@pytest.fixture(scope="session")
def small_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Small profile with faults, seed 42, reference date 2026-12-30."""
    root = tmp_path_factory.mktemp("small")
    return generate(
        PROFILES["small"], root, DEFAULT_SEED, DEFAULT_REFERENCE_DATE, inject=True
    ).output_dir


@pytest.fixture(scope="session")
def small_clean(small_dir: Path) -> dict[str, list[dict[str, Any]]]:
    return read_variant(small_dir, "clean")


@pytest.fixture(scope="session")
def small_faulty(small_dir: Path) -> dict[str, list[dict[str, Any]]]:
    return read_variant(small_dir, "faulty")


@pytest.fixture(scope="session")
def small_expected_errors(small_dir: Path) -> dict[str, Any]:
    return json.loads(
        (small_dir / "expected" / "expected_errors.json").read_text(encoding="utf-8")
    )


@pytest.fixture(scope="session")
def demo_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("demo")
    return generate(
        PROFILES["demo"], root, DEFAULT_SEED, DEFAULT_REFERENCE_DATE
    ).output_dir
