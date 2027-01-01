"""Load and validate local pipeline configuration.

Values come from two places, in this order of precedence:

1. Operating system environment variables (highest).
2. The project-local ``.env`` file (optional, ignored by Git).

Non-secret settings fall back to the defaults below. MYSQL_PASSWORD has no
default and is only required when MySQL settings are requested, so importing
this module never needs credentials.

Importing this module has no side effects: it does not read files, change
``os.environ``, or open database or network connections.

Run ``python -m config.settings`` from the project root to validate the
current configuration without connecting to anything.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse

from dotenv import dotenv_values

# config/settings.py -> config/ -> project root. Independent of the working directory.
PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent
ENV_FILE: Path = PROJECT_ROOT / ".env"

# Non-secret defaults from architecture section 11.
DEFAULT_MYSQL_HOST = "127.0.0.1"
DEFAULT_MYSQL_PORT = 3306
DEFAULT_MYSQL_DATABASE = "document_management_db"
# The second explicitly approved local database. It holds only the small
# profile, so the demo rows in DEFAULT_MYSQL_DATABASE are never touched.
SMALL_PROFILE_MYSQL_DATABASE = "document_management_small_db"
DEFAULT_MYSQL_USER = "pipeline_user"
DEFAULT_RECORDS_API_URL = "http://127.0.0.1:8000"

MIN_PORT = 1
MAX_PORT = 65535


class ConfigurationError(ValueError):
    """Raised when a configuration value is missing or invalid.

    Messages name the offending key and never include secret values.
    """


@dataclass(frozen=True)
class MySQLSettings:
    """Connection settings for the local DMS MySQL database."""

    host: str
    port: int
    database: str
    user: str
    # repr=False keeps the password out of printed objects, logs and tracebacks.
    password: str = field(repr=False)


def read_environment(env_file: Path | None = ENV_FILE) -> dict[str, str]:
    """Return merged settings from the ``.env`` file and the OS environment.

    OS environment variables override values from the file. A missing file is
    not an error. Pass ``env_file=None`` to ignore ``.env`` entirely.
    ``os.environ`` is never modified.
    """
    merged: dict[str, str] = {}
    if env_file is not None and env_file.is_file():
        # interpolate=False keeps values literal, e.g. a password containing "$".
        file_values = dotenv_values(env_file, interpolate=False)
        merged.update(
            {key: value for key, value in file_values.items() if value is not None}
        )
    merged.update(os.environ)
    return merged


def _get_text(environ: Mapping[str, str], key: str, default: str | None = None) -> str:
    """Return a stripped, non-blank text value, or the default when the key is unset."""
    raw_value = environ.get(key)
    if raw_value is None:
        if default is None:
            raise ConfigurationError(f"Missing required configuration value: {key}")
        return default
    value = raw_value.strip()
    if not value:
        raise ConfigurationError(f"Configuration value {key} must not be blank")
    return value


def _get_port(environ: Mapping[str, str], key: str, default: int) -> int:
    """Return a TCP port between 1 and 65535."""
    raw_value = _get_text(environ, key, str(default))
    try:
        port = int(raw_value)
    except ValueError:
        raise ConfigurationError(
            f"Configuration value {key} must be an integer, got {raw_value!r}"
        ) from None
    if not MIN_PORT <= port <= MAX_PORT:
        raise ConfigurationError(
            f"Configuration value {key} must be between {MIN_PORT} and {MAX_PORT}, "
            f"got {port}"
        )
    return port


def _get_secret(environ: Mapping[str, str], key: str) -> str:
    """Return a required secret. Error messages never contain the value."""
    value = environ.get(key)
    if value is None:
        raise ConfigurationError(f"Missing required configuration value: {key}")
    if not value.strip():
        raise ConfigurationError(f"Configuration value {key} must not be blank")
    # Returned unstripped: leading or trailing spaces may be part of a password.
    return value


def get_mysql_settings(environ: Mapping[str, str] | None = None) -> MySQLSettings:
    """Build validated MySQL settings.

    ``environ`` defaults to :func:`read_environment`. Pass a mapping to test
    with synthetic values. Fails before any connection is attempted.
    """
    if environ is None:
        environ = read_environment()
    return MySQLSettings(
        host=_get_text(environ, "MYSQL_HOST", DEFAULT_MYSQL_HOST),
        port=_get_port(environ, "MYSQL_PORT", DEFAULT_MYSQL_PORT),
        database=_get_text(environ, "MYSQL_DATABASE", DEFAULT_MYSQL_DATABASE),
        user=_get_text(environ, "MYSQL_USER", DEFAULT_MYSQL_USER),
        password=_get_secret(environ, "MYSQL_PASSWORD"),
    )


def get_records_api_url(environ: Mapping[str, str] | None = None) -> str:
    """Return the validated RMS records API base URL, without a trailing slash."""
    if environ is None:
        environ = read_environment()
    url = _get_text(environ, "RECORDS_API_URL", DEFAULT_RECORDS_API_URL)
    # Error messages omit the URL itself because it could embed credentials.
    try:
        parsed = urlparse(url)
    except ValueError:
        raise ConfigurationError(
            "Configuration value RECORDS_API_URL is not a valid URL"
        ) from None
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ConfigurationError(
            "Configuration value RECORDS_API_URL must be an http(s) URL with a hostname"
        )
    port_error = ConfigurationError(
        "Configuration value RECORDS_API_URL must use a port between "
        f"{MIN_PORT} and {MAX_PORT}"
    )
    try:
        # Raises ValueError for non-numeric, negative or above-65535 ports.
        port = parsed.port
    except ValueError:
        raise port_error from None
    # urlparse accepts port 0 and reads an empty port ("host:") as no port.
    if port == 0 or (port is None and parsed.netloc.endswith(":")):
        raise port_error
    return url.rstrip("/")


def main() -> int:
    """Validate configuration and print a summary with the password masked."""
    environ = read_environment()
    try:
        mysql = get_mysql_settings(environ)
        records_api_url = get_records_api_url(environ)
    except ConfigurationError as error:
        print(f"Configuration error: {error}", file=sys.stderr)
        return 1

    print("Configuration is valid.")
    print(f"  MYSQL_HOST={mysql.host}")
    print(f"  MYSQL_PORT={mysql.port}")
    print(f"  MYSQL_DATABASE={mysql.database}")
    print(f"  MYSQL_USER={mysql.user}")
    print("  MYSQL_PASSWORD=<set, hidden>")
    print(f"  RECORDS_API_URL={records_api_url}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
