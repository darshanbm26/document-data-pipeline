"""Command-line entry point for fixture generation (no database access).

Examples, from the project root with the virtual environment active::

    python -m data_generator --profile demo
    python -m data_generator --profile small
    python -m data_generator --profile small --inject-faults
    python -m data_generator --profile scale --chunk-size 1000

MySQL loading is a separate, explicit command: ``python -m
data_generator.mysql_loader``. Generation never needs MySQL credentials.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from datetime import date
from pathlib import Path

from config.settings import PROJECT_ROOT
from data_generator.generator import OutputExistsError, generate
from data_generator.profiles import (
    DEFAULT_CHUNK_SIZE,
    DEFAULT_REFERENCE_DATE,
    DEFAULT_SEED,
    PROFILES,
    get_profile,
)
from data_generator.validation import FixtureValidationError

DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "data" / "generated"


def _iso_date(text: str) -> date:
    try:
        return date.fromisoformat(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected YYYY-MM-DD, got {text!r}") from None


def _positive_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected an integer, got {text!r}") from None
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m data_generator",
        description=(
            "Generate deterministic synthetic source fixtures into "
            "<output-dir>/<profile>/. An existing profile folder is never overwritten."
        ),
    )
    parser.add_argument("--profile", required=True, choices=sorted(PROFILES))
    parser.add_argument(
        "--seed", type=int, default=DEFAULT_SEED, help="default: %(default)s"
    )
    parser.add_argument(
        "--reference-date",
        type=_iso_date,
        default=DEFAULT_REFERENCE_DATE,
        help="UTC reporting date; every generated event is earlier (default: "
        "%(default)s)",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help="parent folder of the profile folder (default: data/generated)",
    )
    parser.add_argument(
        "--chunk-size",
        type=_positive_int,
        default=DEFAULT_CHUNK_SIZE,
        help="documents generated and written per chunk (default: %(default)s)",
    )
    parser.add_argument(
        "--inject-faults",
        action="store_true",
        help="also write a faulty copy, test extracts and expected errors "
        "(small and scale only)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.inject_faults and args.profile == "demo":
        parser.error("--inject-faults is not available for the demo profile")
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    try:
        result = generate(
            get_profile(args.profile),
            args.output_dir,
            seed=args.seed,
            reference_date=args.reference_date,
            chunk_size=args.chunk_size,
            inject=args.inject_faults,
        )
    except (OutputExistsError, FixtureValidationError, ValueError) as error:
        print(f"Generation failed: {error}", file=sys.stderr)
        return 1

    summary = result.summary
    print(f"Profile {summary['profile']} written to {result.output_dir}")
    print(f"  seed={summary['seed']} reference_date={summary['reference_date']}")
    for entry in summary["files"]:
        rows = "" if entry["rows"] is None else f"{entry['rows']:>8} rows  "
        print(f"  {rows}{entry['sha256'][:12]}  {entry['path']}")
    return 0
