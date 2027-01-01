"""``python -m ingestion``: arguments, summaries, exit codes and safe errors.

The real .env is never read: configuration is supplied as a synthetic
mapping, and MySQL and the RMS API are fakes. Nothing is contacted.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import mysql.connector
import pytest

from config import settings
from ingestion import cli
from tests.unit.ingestion_support import (
    SYNTHETIC_PASSWORD,
    SYNTHETIC_TOKEN,
    FakeConnector,
    api_client,
    never_connect,
    tables_from_fixture,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ENVIRON = {
    "MYSQL_HOST": "127.0.0.1",
    "MYSQL_PORT": "3306",
    "MYSQL_DATABASE": "document_management_db",
    "MYSQL_USER": "synthetic_user",
    "MYSQL_PASSWORD": SYNTHETIC_PASSWORD,
    "RECORDS_API_URL": f"http://apiuser:{SYNTHETIC_TOKEN}@127.0.0.1:8000",
}
# Full small extraction reads the isolated small database (MYSQL_DATABASE).
SMALL_ENVIRON = ENVIRON | {"MYSQL_DATABASE": "document_management_small_db"}


@pytest.fixture(autouse=True)
def forbid_real_configuration(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*args, **kwargs):
        raise AssertionError("tests must not read the real environment or .env")

    monkeypatch.setattr(cli, "read_environment", refuse)
    monkeypatch.setattr(settings, "read_environment", refuse)
    monkeypatch.setattr(mysql.connector, "connect", never_connect)


def parse(*argv: str):
    return cli.build_parser().parse_args(list(argv))


def extract_args(demo_dir: Path, output: Path, *extra: str):
    return parse(
        "extract",
        "--profile",
        "demo",
        "--source-dir",
        str(demo_dir.parent),
        "--output-dir",
        str(output),
        *extra,
    )


def assert_no_secrets(text: str) -> None:
    assert SYNTHETIC_PASSWORD not in text
    assert SYNTHETIC_TOKEN not in text
    assert "apiuser" not in text


# --- Help ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("argv", "expected"),
    [
        ([], ["extract", "verify"]),
        (
            ["extract"],
            [
                "--profile",
                "--variant",
                "--batch-id",
                "--output-dir",
                "--source-dir",
                "--chunk-size",
                "--page-size",
            ],
        ),
        (["verify"], ["--batch-id", "--output-dir", "independently"]),
    ],
)
def test_help_is_useful(argv: list[str], expected: list[str]) -> None:
    completed = subprocess.run(
        [sys.executable, "-m", "ingestion", *argv, "--help"],
        cwd=REPOSITORY_ROOT,
        env={"PATH": "", "PYTHONPATH": str(REPOSITORY_ROOT)},
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )
    for text in expected:
        assert text in completed.stdout


@pytest.mark.parametrize(
    "argv",
    [
        ["extract"],
        ["extract", "--profile", "huge"],
        ["extract", "--profile", "small", "--page-size", "0"],
        ["extract", "--profile", "small", "--page-size", "1001"],
        ["extract", "--profile", "small", "--chunk-size", "0"],
        ["verify"],
        ["unknown"],
    ],
)
def test_invalid_arguments_exit_with_usage_error(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        parse(*argv)
    assert caught.value.code == 2


# --- Extract -------------------------------------------------------------------


def test_demo_extract_prints_a_summary_and_verifies(
    demo_dir: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    connector = FakeConnector(tables_from_fixture(demo_dir / "clean"))
    code = cli.run_extract(
        extract_args(demo_dir, tmp_path, "--batch-id", "demo-cli"),
        environ=ENVIRON,
        mysql_connect=connector,
    )
    out = capsys.readouterr()
    assert code == 0, out.err
    assert "Batch demo-cli published: demo (3 inputs)" in out.out
    for line in ("departments", "employees", "documents"):
        assert line in out.out
    assert "      2 rows" in out.out and "      4 rows" in out.out
    assert "sha256 " in out.out
    assert "Verification: PASSED (3 files)" in out.out
    assert_no_secrets(out.out + out.err)

    code = cli.run_verify(
        parse("verify", "--batch-id", "demo-cli", "--output-dir", str(tmp_path))
    )
    out = capsys.readouterr()
    assert code == 0 and "Verification: PASSED (3 files)" in out.out


def test_full_extract_through_the_cli(
    small_dir: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    args = parse(
        "extract",
        "--profile",
        "small",
        "--variant",
        "faulty",
        "--source-dir",
        str(small_dir.parent),
        "--output-dir",
        str(tmp_path),
        "--batch-id",
        "small-cli",
        "--page-size",
        "400",
        "--chunk-size",
        "300",
    )
    records = small_dir / "faulty" / "rms" / "records.jsonl"
    with api_client(records, "small", "faulty") as client:
        code = cli.run_extract(
            args,
            environ=SMALL_ENVIRON,
            mysql_connect=FakeConnector(tables_from_fixture(small_dir / "faulty")),
            records_client=client,
        )
    out = capsys.readouterr()
    assert code == 0, out.err
    assert "published: full (6 inputs)" in out.out
    assert "RMS: 3 pages, 0 retries" in out.out
    assert (
        "overlap (informational): RMS records whose document_id is in DMS "
        "documents: 999/1000 (99.9%)"
    ) in out.out
    assert "Verification: PASSED (6 files)" in out.out


def test_demo_faulty_is_refused(demo_dir: Path, tmp_path: Path, capsys) -> None:
    code = cli.run_extract(
        extract_args(demo_dir, tmp_path, "--variant", "faulty"),
        environ=ENVIRON,
        mysql_connect=never_connect,
    )
    assert code == 2
    assert "no faulty variant" in capsys.readouterr().err


def test_missing_password_fails_before_connecting(
    demo_dir: Path, tmp_path: Path, capsys
) -> None:
    environ = {k: v for k, v in ENVIRON.items() if k != "MYSQL_PASSWORD"}
    code = cli.run_extract(
        extract_args(demo_dir, tmp_path), environ=environ, mysql_connect=never_connect
    )
    assert code == 1
    assert "Missing required configuration value: MYSQL_PASSWORD" in (
        capsys.readouterr().err
    )
    assert list(tmp_path.iterdir()) == []


def test_invalid_api_url_fails_before_connecting(
    small_dir: Path, tmp_path: Path, capsys
) -> None:
    environ = ENVIRON | {"RECORDS_API_URL": "ftp://127.0.0.1"}
    args = parse("extract", "--profile", "small", "--output-dir", str(tmp_path))
    assert cli.run_extract(args, environ=environ, mysql_connect=never_connect) == 1
    assert "RECORDS_API_URL" in capsys.readouterr().err


def test_mysql_errors_are_reported_without_credentials(
    demo_dir: Path, tmp_path: Path, capsys
) -> None:
    def denied(**kwargs):
        assert kwargs["password"] == SYNTHETIC_PASSWORD
        raise mysql.connector.errors.ProgrammingError(
            msg="Access denied for user 'synthetic_user'@'localhost'", errno=1045
        )

    code = cli.run_extract(
        extract_args(demo_dir, tmp_path), environ=ENVIRON, mysql_connect=denied
    )
    out = capsys.readouterr()
    assert code == 1
    assert "nothing published: MySQL error 1045: Access denied" in out.err
    assert_no_secrets(out.out + out.err)
    assert list(tmp_path.iterdir()) == []  # staging removed too


def test_rms_errors_are_reported_without_credentials(
    small_dir: Path, tmp_path: Path, capsys
) -> None:
    # No RMS client is injected: the CLI builds one from RECORDS_API_URL, which
    # holds synthetic credentials. The request fails because the fake session
    # is never reachable: nothing listens and the URL must not leak.
    import requests

    def refuse(self, *args, **kwargs):
        raise requests.ConnectionError(
            f"Max retries exceeded with url: {ENVIRON['RECORDS_API_URL']}/health"
        )

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(requests.Session, "get", refuse)
        args = parse(
            "extract",
            "--profile",
            "small",
            "--source-dir",
            str(small_dir.parent),
            "--output-dir",
            str(tmp_path),
        )
        code = cli.run_extract(
            args,
            environ=SMALL_ENVIRON,
            mysql_connect=FakeConnector(tables_from_fixture(small_dir / "clean")),
        )
    out = capsys.readouterr()
    assert code == 1
    assert "RMS API request for /health failed (ConnectionError)" in out.err
    assert_no_secrets(out.out + out.err)
    assert list(tmp_path.iterdir()) == []


def test_existing_batch_is_refused(demo_dir: Path, tmp_path: Path, capsys) -> None:
    (tmp_path / "demo-taken").mkdir()
    code = cli.run_extract(
        extract_args(demo_dir, tmp_path, "--batch-id", "demo-taken"),
        environ=ENVIRON,
        mysql_connect=never_connect,
    )
    assert code == 1
    assert "already exists and is never overwritten" in capsys.readouterr().err


# --- Verify --------------------------------------------------------------------


def test_verify_reports_problems_with_exit_code_1(
    demo_dir: Path, tmp_path: Path, capsys
) -> None:
    connector = FakeConnector(tables_from_fixture(demo_dir / "clean"))
    cli.run_extract(
        extract_args(demo_dir, tmp_path, "--batch-id", "demo-broken"),
        environ=ENVIRON,
        mysql_connect=connector,
    )
    capsys.readouterr()
    (tmp_path / "demo-broken" / "employees.csv").write_text("changed\n", "utf-8")
    code = cli.main(
        ["verify", "--batch-id", "demo-broken", "--output-dir", str(tmp_path)]
    )
    out = capsys.readouterr()
    assert code == 1
    assert "Verification: FAILED (1 problems)" in out.err
    assert "employees: employees.csv has" in out.err


def test_verify_refuses_unsafe_batch_ids(tmp_path: Path, capsys) -> None:
    code = cli.main(["verify", "--batch-id", "../etc", "--output-dir", str(tmp_path)])
    assert code == 2
    assert "Invalid batch ID" in capsys.readouterr().err


def test_verify_missing_batch(tmp_path: Path, capsys) -> None:
    code = cli.main(["verify", "--batch-id", "absent", "--output-dir", str(tmp_path)])
    assert code == 1
    assert "batch folder not found" in capsys.readouterr().err


def test_small_profile_with_the_demo_database_is_refused(
    small_dir: Path, tmp_path: Path, capsys
) -> None:
    # MYSQL_DATABASE left at the demo database: refused before any connection.
    args = parse(
        "extract",
        "--profile",
        "small",
        "--source-dir",
        str(small_dir.parent),
        "--output-dir",
        str(tmp_path),
    )
    with api_client(small_dir / "clean" / "rms" / "records.jsonl") as client:
        code = cli.run_extract(
            args, environ=ENVIRON, mysql_connect=never_connect, records_client=client
        )
    out = capsys.readouterr()
    assert code == 1
    assert "set MYSQL_DATABASE=document_management_small_db" in out.err
    assert_no_secrets(out.out + out.err)
    assert list(tmp_path.iterdir()) == []


def test_demo_profile_with_the_small_database_is_refused(
    demo_dir: Path, tmp_path: Path, capsys
) -> None:
    code = cli.run_extract(
        extract_args(demo_dir, tmp_path),
        environ=SMALL_ENVIRON,
        mysql_connect=never_connect,
    )
    assert code == 1
    assert "set MYSQL_DATABASE=document_management_db" in capsys.readouterr().err
