"""Command-line interface of ``python -m data_generator``."""

from __future__ import annotations

import subprocess
import sys
from datetime import date
from pathlib import Path

import pytest

from config.settings import PROJECT_ROOT
from data_generator.cli import build_parser, main


def test_defaults_match_the_architecture() -> None:
    args = build_parser().parse_args(["--profile", "demo"])
    assert args.seed == 42
    assert args.reference_date == date(2026, 12, 30)
    assert args.chunk_size == 1000
    assert args.output_dir == PROJECT_ROOT / "data" / "generated"
    assert args.inject_faults is False


def test_demo_generation_writes_and_reports(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["--profile", "demo", "--output-dir", str(tmp_path)]) == 0
    assert (tmp_path / "demo" / "clean" / "dms" / "documents.jsonl").is_file()
    assert "Profile demo written to" in capsys.readouterr().out


def test_existing_output_is_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    main(["--profile", "demo", "--output-dir", str(tmp_path)])
    capsys.readouterr()
    assert main(["--profile", "demo", "--output-dir", str(tmp_path)]) == 1
    assert "never overwritten" in capsys.readouterr().err


@pytest.mark.parametrize(
    "arguments",
    [
        ["--profile", "demo", "--inject-faults"],
        ["--profile", "tiny"],
        ["--profile", "small", "--chunk-size", "0"],
        ["--profile", "small", "--reference-date", "30/12/2026"],
        ["--profile", "small", "--seed", "forty-two"],
    ],
)
def test_invalid_arguments_are_rejected(arguments: list[str], tmp_path: Path) -> None:
    with pytest.raises(SystemExit) as caught:
        main([*arguments, "--output-dir", str(tmp_path)])
    assert caught.value.code == 2
    assert list(tmp_path.iterdir()) == []


def test_generation_never_imports_the_mysql_connector() -> None:
    """Generation-only commands need no database driver or credentials."""
    code = (
        "import sys, data_generator.cli, data_generator.generator; "
        "print('mysql.connector' in sys.modules)"
    )
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.strip() == "False"
