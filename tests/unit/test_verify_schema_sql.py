"""Static checks of database/003_verify_schema.sql (no MySQL needed).

The database identity check must accept exactly the two approved databases,
the same names the loader and the extractor allow, and keep reporting any
other database as unexpected.
"""

from __future__ import annotations

import re
from pathlib import Path

from config.settings import DEFAULT_MYSQL_DATABASE, SMALL_PROFILE_MYSQL_DATABASE
from data_generator.mysql_loader import ALLOWED_DATABASES
from ingestion.contracts import PROFILE_DATABASES

SCRIPT = Path(__file__).resolve().parents[2] / "database" / "003_verify_schema.sql"
IDENTITY_CASE = re.compile(
    r"CASE\s+WHEN DATABASE\(\) IN \((?P<names>[^)]*)\) THEN 'OK'\s+"
    r"WHEN DATABASE\(\) IS NULL THEN 'NO DATABASE SELECTED'\s+"
    r"ELSE 'UNEXPECTED DATABASE'\s+END\s+AS database_status;"
)


def approved_names() -> set[str]:
    match = IDENTITY_CASE.search(SCRIPT.read_text(encoding="utf-8"))
    assert match, "database identity check not found"
    return set(re.findall(r"'([^']+)'", match["names"]))


def test_identity_check_accepts_exactly_the_two_approved_databases() -> None:
    assert approved_names() == {DEFAULT_MYSQL_DATABASE, SMALL_PROFILE_MYSQL_DATABASE}


def test_sql_loader_and_extractor_agree_on_the_approved_databases() -> None:
    assert approved_names() == set(ALLOWED_DATABASES)
    assert set(PROFILE_DATABASES.values()) == approved_names()


def test_script_stays_read_only() -> None:
    # Every statement must start with SELECT or SHOW (SHOW CREATE TABLE only
    # reads a definition). Comments are removed first.
    text = SCRIPT.read_text(encoding="utf-8")
    code = "\n".join(line.split("--", 1)[0] for line in text.splitlines())
    statements = [part.strip() for part in code.split(";") if part.strip()]
    assert statements
    for statement in statements:
        assert statement.split()[0].upper() in {"SELECT", "SHOW"}, statement[:40]
