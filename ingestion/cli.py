"""Command-line interface: ``python -m ingestion extract|verify``.

Examples, from the project root with the virtual environment active::

    python -m ingestion extract --profile demo
    python -m ingestion extract --profile small
    python -m ingestion extract --profile small --variant faulty
    python -m ingestion verify --batch-id demo-20270101T101500Z

``extract`` reads MySQL settings (and RECORDS_API_URL in full mode) from the
environment or the ignored ``.env`` file through config.settings, and fails
before connecting if a setting is missing. ``verify`` needs no configuration,
database or API. Credentials are never printed.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from config.settings import (
    PROJECT_ROOT,
    ConfigurationError,
    get_mysql_settings,
    get_records_api_url,
    read_environment,
)
from ingestion.batch import ExtractionError
from ingestion.contracts import DEMO_MODE, PROFILE_MODES, VARIANTS, mode_for_profile
from ingestion.dms import MAX_CHUNK_SIZE
from ingestion.pipeline import DEFAULT_CHUNK_SIZE, ExtractionRequest, extract_batch
from ingestion.rms import DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE, MIN_PAGE_SIZE, RecordsClient
from ingestion.verify import VerificationResult, verify_batch

DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "data" / "extracted"
DEFAULT_SOURCE_DIR = PROJECT_ROOT / "data" / "generated"


def _bounded_int(low: int, high: int) -> Callable[[str], int]:
    def parse(text: str) -> int:
        try:
            value = int(text)
        except ValueError:
            raise argparse.ArgumentTypeError(
                f"expected an integer, got {text!r}"
            ) from None
        if not low <= value <= high:
            raise argparse.ArgumentTypeError(f"must be between {low} and {high}")
        return value

    return parse


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion",
        description=(
            "Extract source systems into an immutable, verified batch under "
            "data/extracted/<batch_id>/, or verify an existing batch."
        ),
    )
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    extract = commands.add_parser(
        "extract",
        help="extract a demo or full batch and write manifest.json last",
        description=(
            "Demo profile: departments.csv, employees.csv and documents.parquet. "
            "small and scale: all six datasets, including document_versions from "
            "MySQL, records from the RMS API and document_activities from the WMS "
            "drop. EMS and WMS files are read from "
            "<source-dir>/<profile>/<variant>/. MYSQL_DATABASE must be the "
            "profile's database (demo and scale: document_management_db; small: "
            "document_management_small_db), and in full mode the RMS API must "
            "report the same profile and variant. The batch is published only after "
            "it passes verification; an existing batch is never overwritten."
        ),
    )
    extract.add_argument("--profile", required=True, choices=list(PROFILE_MODES))
    extract.add_argument(
        "--variant",
        choices=VARIANTS,
        default="clean",
        help="source variant; demo supports clean only (default: %(default)s)",
    )
    extract.add_argument(
        "--batch-id",
        help="immutable batch ID: 1-64 letters, digits, '-' or '_' "
        "(default: <profile>[-<variant>]-<UTC time>, e.g. demo-20270101T101500Z)",
    )
    extract.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help="parent folder of batch folders (default: data/extracted)",
    )
    extract.add_argument(
        "--source-dir",
        type=Path,
        default=DEFAULT_SOURCE_DIR,
        help="parent folder of the EMS and WMS file drops (default: data/generated)",
    )
    extract.add_argument(
        "--chunk-size",
        type=_bounded_int(1, MAX_CHUNK_SIZE),
        default=DEFAULT_CHUNK_SIZE,
        help="MySQL rows fetched and written per Parquet row group, and CSV rows "
        "checked per chunk (default: %(default)s)",
    )
    extract.add_argument(
        "--page-size",
        type=_bounded_int(MIN_PAGE_SIZE, MAX_PAGE_SIZE),
        default=DEFAULT_PAGE_SIZE,
        help=f"RMS records per API page, {MIN_PAGE_SIZE} to {MAX_PAGE_SIZE} "
        "(default: %(default)s)",
    )

    verify = commands.add_parser(
        "verify",
        help="verify a batch's manifest, sizes, checksums and record counts",
        description=(
            "Check manifest structure, required datasets for the batch's mode, "
            "file names, sizes and SHA-256 (before parsing), then count records "
            "independently. Needs no MySQL or RMS API. Exit code 1 on failure."
        ),
    )
    verify.add_argument("--batch-id", required=True)
    verify.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help="parent folder of batch folders (default: data/extracted)",
    )
    return parser


def _print_verification(result: VerificationResult) -> None:
    if result.ok:
        print(f"Verification: PASSED ({len(result.counted)} files)")
        return
    print(f"Verification: FAILED ({len(result.errors)} problems)", file=sys.stderr)
    for error in result.errors:
        print(f"  - {error}", file=sys.stderr)


def _print_files(manifest: Mapping[str, Any]) -> None:
    for entry in manifest["files"]:
        print(
            f"  {entry['dataset']:<20} {entry['source_system']}  "
            f"{entry['row_count']:>7} rows  {entry['bytes']:>10} bytes  "
            f"sha256 {entry['sha256']}"
        )


def run_extract(
    args: argparse.Namespace,
    environ: Mapping[str, str] | None = None,
    mysql_connect: Callable[..., Any] | None = None,
    records_client: RecordsClient | None = None,
) -> int:
    mode = mode_for_profile(args.profile)
    if mode == DEMO_MODE and args.variant != "clean":
        print(
            "Extraction refused: the demo profile has no faulty variant",
            file=sys.stderr,
        )
        return 2
    if environ is None:
        environ = read_environment()
    try:
        settings = get_mysql_settings(environ)
        if mode != DEMO_MODE and records_client is None:
            records_client = RecordsClient(get_records_api_url(environ))
    except ConfigurationError as error:
        print(f"Configuration error: {error}", file=sys.stderr)
        return 1

    import mysql.connector  # only extraction needs the connector

    connect = mysql_connect or mysql.connector.connect
    request = ExtractionRequest(
        profile=args.profile,
        variant=args.variant,
        batch_id=args.batch_id,
        output_dir=args.output_dir,
        source_dir=args.source_dir,
        chunk_size=args.chunk_size,
        page_size=args.page_size,
    )
    try:
        result = extract_batch(
            request,
            mysql_settings=settings,
            mysql_connect=connect,
            records_client=records_client if mode != DEMO_MODE else None,
        )
    except (ExtractionError, ValueError) as error:
        print(f"Extraction failed, nothing published: {error}", file=sys.stderr)
        return 1
    except mysql.connector.Error as error:
        # errno and server message only; settings and passwords are never shown.
        print(
            f"Extraction failed, nothing published: MySQL error {error.errno}: "
            f"{error.msg}",
            file=sys.stderr,
        )
        return 1
    except OSError as error:
        print(
            "Extraction failed, nothing published: file system error "
            f"({type(error).__name__}: {error.strerror})",
            file=sys.stderr,
        )
        return 1

    manifest = result.manifest
    label = "demo (3 inputs)" if mode == DEMO_MODE else "full (6 inputs)"
    print(f"Batch {result.batch_id} published: {label}")
    print(
        f"  profile={manifest['profile']} variant={manifest['variant']} "
        f"as_of_utc={manifest['as_of_utc']} run_id={result.run_id}"
    )
    _print_files(manifest)
    if result.rms_pages:
        print(f"  RMS: {result.rms_pages} pages, {result.rms_retries} retries")
    for line in result.overlap:
        print(f"  overlap (informational): {line}")
    _print_verification(result.verification)
    return 0 if result.verification.ok else 1


def run_verify(args: argparse.Namespace) -> int:
    try:
        result = verify_batch(args.output_dir, args.batch_id)
    except ValueError as error:
        print(f"Verification refused: {error}", file=sys.stderr)
        return 2
    print(f"Batch {args.batch_id}")
    if result.manifest is not None and result.ok:
        manifest = result.manifest
        print(
            f"  profile={manifest['profile']} mode={manifest['mode']} "
            f"variant={manifest['variant']} as_of_utc={manifest['as_of_utc']}"
        )
        _print_files(manifest)
    _print_verification(result)
    return 0 if result.ok else 1


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(message)s")
    if args.command == "extract":
        return run_extract(args)
    return run_verify(args)
