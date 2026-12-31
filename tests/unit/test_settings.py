"""Unit tests for config.settings.

All values are synthetic. The tests never read the real project .env file,
never connect to MySQL and never make network requests.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from config import settings
from config.settings import (
    ConfigurationError,
    MySQLSettings,
    get_mysql_settings,
    get_records_api_url,
    read_environment,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SYNTHETIC_PASSWORD = "SYNTHETIC-test-password-not-real"
CONFIG_KEYS = (
    "MYSQL_HOST",
    "MYSQL_PORT",
    "MYSQL_DATABASE",
    "MYSQL_USER",
    "MYSQL_PASSWORD",
    "RECORDS_API_URL",
)


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove real configuration variables and forbid reading the real .env."""
    for key in CONFIG_KEYS:
        monkeypatch.delenv(key, raising=False)

    real_dotenv_values = settings.dotenv_values

    def guarded_dotenv_values(path, *args, **kwargs):
        if Path(path).resolve() == settings.ENV_FILE.resolve():
            raise AssertionError("Tests must not read the real project .env file")
        return real_dotenv_values(path, *args, **kwargs)

    monkeypatch.setattr(settings, "dotenv_values", guarded_dotenv_values)


@pytest.fixture
def valid_environ() -> dict[str, str]:
    return {
        "MYSQL_HOST": "db.synthetic.test",
        "MYSQL_PORT": "3307",
        "MYSQL_DATABASE": "synthetic_db",
        "MYSQL_USER": "synthetic_user",
        "MYSQL_PASSWORD": SYNTHETIC_PASSWORD,
    }


@pytest.fixture
def env_file(tmp_path: Path):
    """Return a function that writes a temporary dotenv file."""

    def write(content: str) -> Path:
        path = tmp_path / "synthetic.env"
        path.write_text(content, encoding="utf-8")
        return path

    return write


def run_isolated_python(code: str, cwd: Path) -> subprocess.CompletedProcess[str]:
    """Run code in a fresh interpreter with no inherited configuration values."""
    environment = {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(REPOSITORY_ROOT),
    }
    return subprocess.run(
        [sys.executable, "-c", code],
        cwd=cwd,
        env=environment,
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )


# --- MySQL settings ---------------------------------------------------------


def test_valid_mysql_configuration_loads(valid_environ):
    assert get_mysql_settings(valid_environ) == MySQLSettings(
        host="db.synthetic.test",
        port=3307,
        database="synthetic_db",
        user="synthetic_user",
        password=SYNTHETIC_PASSWORD,
    )


@pytest.mark.parametrize(
    ("key", "attribute", "expected"),
    [
        ("MYSQL_HOST", "host", "127.0.0.1"),
        ("MYSQL_PORT", "port", 3306),
        ("MYSQL_DATABASE", "database", "document_management_db"),
        ("MYSQL_USER", "user", "pipeline_user"),
    ],
)
def test_default_applied_when_value_absent(valid_environ, key, attribute, expected):
    del valid_environ[key]
    assert getattr(get_mysql_settings(valid_environ), attribute) == expected


def test_password_is_the_only_required_mysql_value():
    mysql = get_mysql_settings({"MYSQL_PASSWORD": SYNTHETIC_PASSWORD})
    assert (mysql.host, mysql.port, mysql.database, mysql.user) == (
        "127.0.0.1",
        3306,
        "document_management_db",
        "pipeline_user",
    )


@pytest.mark.parametrize(("raw_port", "expected"), [("3306", 3306), (" 3307 ", 3307)])
def test_port_converted_to_integer(valid_environ, raw_port, expected):
    valid_environ["MYSQL_PORT"] = raw_port
    port = get_mysql_settings(valid_environ).port
    assert port == expected
    assert isinstance(port, int)


def test_missing_password_raises_configuration_error(valid_environ):
    del valid_environ["MYSQL_PASSWORD"]
    with pytest.raises(
        ConfigurationError, match="Missing required configuration value: MYSQL_PASSWORD"
    ):
        get_mysql_settings(valid_environ)


@pytest.mark.parametrize("blank", ["", " ", "\t \n"], ids=["empty", "space", "mixed"])
def test_blank_password_rejected(valid_environ, blank):
    valid_environ["MYSQL_PASSWORD"] = blank
    with pytest.raises(ConfigurationError, match="MYSQL_PASSWORD must not be blank"):
        get_mysql_settings(valid_environ)


@pytest.mark.parametrize(
    "password",
    [
        "Synthetic!@#%^&*()-_=+[]{};:,.<>/?|~`",
        "synthetic'quote\"double\\backslash",
        "  synthetic padded password  ",
        "synthetic-ünïcødé-密码",
    ],
    ids=["symbols", "quotes", "surrounding-spaces", "unicode"],
)
def test_valid_password_preserved_exactly(valid_environ, password):
    valid_environ["MYSQL_PASSWORD"] = password
    assert get_mysql_settings(valid_environ).password == password


@pytest.mark.parametrize("raw_port", ["abc", "33o6", "3306.0", "1e3", "port3306"])
def test_non_integer_port_rejected(valid_environ, raw_port):
    valid_environ["MYSQL_PORT"] = raw_port
    with pytest.raises(ConfigurationError, match="MYSQL_PORT must be an integer"):
        get_mysql_settings(valid_environ)


@pytest.mark.parametrize("raw_port", ["0", "-1", "65536", "100000"])
def test_out_of_range_port_rejected(valid_environ, raw_port):
    valid_environ["MYSQL_PORT"] = raw_port
    with pytest.raises(
        ConfigurationError, match="MYSQL_PORT must be between 1 and 65535"
    ):
        get_mysql_settings(valid_environ)


@pytest.mark.parametrize("raw_port", ["1", "65535"])
def test_boundary_ports_accepted(valid_environ, raw_port):
    valid_environ["MYSQL_PORT"] = raw_port
    assert get_mysql_settings(valid_environ).port == int(raw_port)


@pytest.mark.parametrize("blank", ["", "   "], ids=["empty", "spaces"])
@pytest.mark.parametrize(
    "key", ["MYSQL_HOST", "MYSQL_PORT", "MYSQL_DATABASE", "MYSQL_USER"]
)
def test_blank_text_value_rejected_instead_of_defaulted(valid_environ, key, blank):
    valid_environ[key] = blank
    with pytest.raises(ConfigurationError, match=f"{key} must not be blank"):
        get_mysql_settings(valid_environ)


def test_text_values_are_stripped(valid_environ):
    valid_environ["MYSQL_HOST"] = "  db.synthetic.test  "
    assert get_mysql_settings(valid_environ).host == "db.synthetic.test"


# --- Records API URL --------------------------------------------------------


def test_default_records_api_url_used_when_absent():
    assert get_records_api_url({}) == "http://127.0.0.1:8000"


def test_records_api_url_does_not_require_mysql_credentials():
    environ = {"RECORDS_API_URL": "http://127.0.0.1:8001"}
    assert get_records_api_url(environ) == "http://127.0.0.1:8001"


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("http://127.0.0.1:8000", "http://127.0.0.1:8000"),
        ("https://records.synthetic.test", "https://records.synthetic.test"),
        ("http://localhost:8000/", "http://localhost:8000"),
        ("http://127.0.0.1:8000/api/", "http://127.0.0.1:8000/api"),
        ("  http://127.0.0.1:8000  ", "http://127.0.0.1:8000"),
        ("http://localhost:8000", "http://localhost:8000"),
        ("https://example.com", "https://example.com"),
        ("https://example.com:443", "https://example.com:443"),
        ("http://localhost:1", "http://localhost:1"),
        ("http://localhost:65535", "http://localhost:65535"),
        ("http://[::1]:8000", "http://[::1]:8000"),
        ("http://[::1]", "http://[::1]"),
    ],
    ids=[
        "http",
        "https",
        "trailing-slash",
        "path",
        "surrounding-spaces",
        "localhost-port",
        "https-default-port",
        "https-explicit-port",
        "minimum-port",
        "maximum-port",
        "ipv6-with-port",
        "ipv6-without-port",
    ],
)
def test_valid_records_api_url_accepted(url, expected):
    assert get_records_api_url({"RECORDS_API_URL": url}) == expected


@pytest.mark.parametrize("blank", ["", "   "], ids=["empty", "spaces"])
def test_blank_records_api_url_rejected(blank):
    with pytest.raises(ConfigurationError, match="RECORDS_API_URL must not be blank"):
        get_records_api_url({"RECORDS_API_URL": blank})


@pytest.mark.parametrize(
    "url",
    [
        "127.0.0.1:8000",
        "localhost:8000",
        "//records.synthetic.test",
        "ftp://records.synthetic.test",
        "file:///tmp/records.json",
        "http://",
        "http://:8000",
    ],
    ids=[
        "missing-scheme-ip",
        "missing-scheme-host",
        "scheme-relative",
        "ftp-scheme",
        "file-scheme",
        "missing-host",
        "port-without-hostname",
    ],
)
def test_invalid_records_api_url_rejected(url):
    with pytest.raises(ConfigurationError, match="RECORDS_API_URL must be an http"):
        get_records_api_url({"RECORDS_API_URL": url})


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1:99999",
        "http://localhost:abc",
        "http://localhost:0",
        "http://localhost:-1",
        "http://localhost:65536",
        "http://localhost:",
        "http://[::1]:",
    ],
    ids=[
        "far-above-range",
        "non-numeric",
        "zero",
        "negative",
        "just-above-range",
        "empty-port",
        "ipv6-empty-port",
    ],
)
def test_records_api_url_with_invalid_port_rejected(url):
    with pytest.raises(
        ConfigurationError,
        match="RECORDS_API_URL must use a port between 1 and 65535",
    ):
        get_records_api_url({"RECORDS_API_URL": url})


def test_malformed_records_api_url_rejected():
    with pytest.raises(ConfigurationError, match="RECORDS_API_URL is not a valid URL"):
        get_records_api_url({"RECORDS_API_URL": "http://[::1"})


@pytest.mark.parametrize(
    "url",
    [
        "http://synthetic-user:SYNTHETIC-url-secret@:8000",
        "http://synthetic-user:SYNTHETIC-url-secret@localhost:99999",
        "ftp://synthetic-user:SYNTHETIC-url-secret@localhost",
        "http://synthetic-user:SYNTHETIC-url-secret@[::1",
    ],
    ids=["missing-host", "invalid-port", "wrong-scheme", "malformed"],
)
def test_records_api_url_errors_do_not_expose_url(url):
    with pytest.raises(ConfigurationError) as error:
        get_records_api_url({"RECORDS_API_URL": url})
    message = str(error.value)
    assert "RECORDS_API_URL" in message
    assert "SYNTHETIC-url-secret" not in message
    assert "synthetic-user" not in message


# --- Environment loading ----------------------------------------------------


def test_explicit_mapping_does_not_read_any_file(monkeypatch, valid_environ):
    def fail_if_called(*args, **kwargs):
        raise AssertionError("dotenv file was read")

    monkeypatch.setattr(settings, "dotenv_values", fail_if_called)
    assert get_mysql_settings(valid_environ).user == "synthetic_user"
    assert get_records_api_url(valid_environ) == "http://127.0.0.1:8000"


def test_temporary_dotenv_file_loads(env_file):
    path = env_file(
        "# synthetic file\n"
        "MYSQL_HOST=file.synthetic.test\n"
        "MYSQL_PORT=3310\n"
        f"MYSQL_PASSWORD={SYNTHETIC_PASSWORD}\n"
        "RECORDS_API_URL=http://127.0.0.1:8010\n"
    )
    environ = read_environment(env_file=path)
    mysql = get_mysql_settings(environ)
    assert (mysql.host, mysql.port, mysql.password) == (
        "file.synthetic.test",
        3310,
        SYNTHETIC_PASSWORD,
    )
    assert get_records_api_url(environ) == "http://127.0.0.1:8010"


def test_os_environment_overrides_dotenv_file(monkeypatch, env_file):
    path = env_file("MYSQL_HOST=file.synthetic.test\nMYSQL_USER=file_user\n")
    monkeypatch.setenv("MYSQL_HOST", "os.synthetic.test")
    environ = read_environment(env_file=path)
    assert environ["MYSQL_HOST"] == "os.synthetic.test"
    assert environ["MYSQL_USER"] == "file_user"


def test_dotenv_value_used_when_os_variable_absent(env_file):
    path = env_file("MYSQL_DATABASE=file_synthetic_db\n")
    assert read_environment(env_file=path)["MYSQL_DATABASE"] == "file_synthetic_db"


def test_missing_dotenv_file_is_not_an_error(tmp_path):
    environ = read_environment(env_file=tmp_path / "does-not-exist.env")
    assert environ == dict(os.environ)
    assert not set(CONFIG_KEYS) & environ.keys()


def test_env_file_none_ignores_dotenv(monkeypatch):
    def fail_if_called(*args, **kwargs):
        raise AssertionError("dotenv file was read")

    monkeypatch.setattr(settings, "dotenv_values", fail_if_called)
    assert read_environment(env_file=None) == dict(os.environ)


def test_dollar_signs_in_dotenv_password_kept_literal(env_file):
    password = "synthetic$HOME${MYSQL_USER}$1"
    path = env_file(f"MYSQL_USER=synthetic_user\nMYSQL_PASSWORD={password}\n")
    environ = read_environment(env_file=path)
    assert get_mysql_settings(environ).password == password


def test_reading_configuration_does_not_modify_os_environ(env_file):
    path = env_file(
        f"MYSQL_HOST=file.synthetic.test\nMYSQL_PASSWORD={SYNTHETIC_PASSWORD}\n"
    )
    before = dict(os.environ)
    get_mysql_settings(read_environment(env_file=path))
    assert dict(os.environ) == before


def test_default_environment_path_uses_read_environment(monkeypatch):
    monkeypatch.setattr(
        settings, "read_environment", lambda: {"MYSQL_PASSWORD": SYNTHETIC_PASSWORD}
    )
    assert get_mysql_settings().password == SYNTHETIC_PASSWORD
    assert get_records_api_url() == "http://127.0.0.1:8000"


def test_project_root_independent_of_working_directory(tmp_path):
    code = (
        "import json\nfrom config import settings\n"
        "print(json.dumps([str(settings.PROJECT_ROOT), str(settings.ENV_FILE)]))"
    )
    for cwd in (tmp_path, REPOSITORY_ROOT / "config"):
        result = run_isolated_python(code, cwd)
        assert json.loads(result.stdout) == [
            str(REPOSITORY_ROOT),
            str(REPOSITORY_ROOT / ".env"),
        ]


# --- Security ---------------------------------------------------------------


def test_password_excluded_from_repr_and_str(valid_environ):
    mysql = get_mysql_settings(valid_environ)
    for text in (repr(mysql), str(mysql)):
        assert SYNTHETIC_PASSWORD not in text
        assert "password" not in text
        assert "synthetic_user" in text


@pytest.mark.parametrize(
    ("override", "key"),
    [
        ({"MYSQL_HOST": " "}, "MYSQL_HOST"),
        ({"MYSQL_PORT": "not-a-port"}, "MYSQL_PORT"),
        ({"MYSQL_PORT": "70000"}, "MYSQL_PORT"),
        ({"MYSQL_DATABASE": ""}, "MYSQL_DATABASE"),
        ({"MYSQL_USER": ""}, "MYSQL_USER"),
        ({"MYSQL_PASSWORD": "   "}, "MYSQL_PASSWORD"),
    ],
)
def test_errors_name_the_key_without_exposing_password(valid_environ, override, key):
    with pytest.raises(ConfigurationError) as error:
        get_mysql_settings({**valid_environ, **override})
    assert key in str(error.value)
    assert SYNTHETIC_PASSWORD not in str(error.value)


def test_configuration_error_is_a_value_error():
    assert issubclass(ConfigurationError, ValueError)


def test_import_has_no_connections_or_credential_loading(tmp_path):
    code = (
        "import json, os, sys\n"
        "import dotenv\n"
        "calls = []\n"
        "original = dotenv.dotenv_values\n"
        "dotenv.dotenv_values = lambda *a, **k: calls.append(a) or original(*a, **k)\n"
        "before = dict(os.environ)\n"
        "import config.settings\n"
        "loaded = [m for m in ('mysql.connector', 'sqlalchemy', 'requests', 'httpx')"
        " if m in sys.modules]\n"
        "print(json.dumps({'dotenv_calls': len(calls), 'loaded': loaded,"
        " 'environ_changed': dict(os.environ) != before}))"
    )
    result = json.loads(run_isolated_python(code, tmp_path).stdout)
    assert result == {"dotenv_calls": 0, "loaded": [], "environ_changed": False}


def test_command_line_check_masks_password(monkeypatch, capsys, valid_environ):
    monkeypatch.setattr(settings, "read_environment", lambda: valid_environ)
    assert settings.main() == 0
    output = capsys.readouterr()
    assert "MYSQL_PASSWORD=<set, hidden>" in output.out
    assert SYNTHETIC_PASSWORD not in output.out + output.err


def test_command_line_check_reports_invalid_key(monkeypatch, capsys, valid_environ):
    monkeypatch.setattr(
        settings, "read_environment", lambda: {**valid_environ, "MYSQL_PORT": "0"}
    )
    assert settings.main() == 1
    output = capsys.readouterr()
    assert "MYSQL_PORT" in output.err
    assert SYNTHETIC_PASSWORD not in output.out + output.err
