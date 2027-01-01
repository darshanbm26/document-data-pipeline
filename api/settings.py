"""Selection of the RMS source fixture served by the mock API.

The fixture is chosen with environment variables, from an allowlist, so no
source code needs editing and no request parameter can name a file:

* ``RMS_PROFILE``: ``small`` (default) or ``scale``
* ``RMS_VARIANT``: ``clean`` (default) or ``faulty``
* ``RMS_DATA_DIR``: parent folder of the generated profiles
  (default ``data/generated`` in the project root)

The fixture path is ``<RMS_DATA_DIR>/<profile>/<variant>/rms/records.jsonl``,
the layout written by the T3 generator. The ``demo`` profile has no RMS data
and is refused rather than replaced by another profile.

Only the operating system environment is read. This API needs no secrets,
so it never reads the private ``.env`` file.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from config.settings import PROJECT_ROOT, ConfigurationError

DEFAULT_DATA_DIR = PROJECT_ROOT / "data" / "generated"
DEFAULT_PROFILE = "small"
DEFAULT_VARIANT = "clean"
RMS_PROFILES = ("small", "scale")
RMS_VARIANTS = ("clean", "faulty")
RECORDS_FILE = Path("rms") / "records.jsonl"


@dataclass(frozen=True)
class RmsFixture:
    """The one records file an application instance serves."""

    label: str  # shown in logs, e.g. "small/clean"; never a path
    path: Path
    # Reported by /health so that a client can confirm which fixture it reads.
    # None when a test builds a fixture without an identity.
    profile: str | None = None
    variant: str | None = None


def get_rms_fixture(environ: Mapping[str, str] | None = None) -> RmsFixture:
    """Resolve the configured fixture. Fails before the server starts."""
    if environ is None:
        environ = os.environ
    profile = environ.get("RMS_PROFILE", DEFAULT_PROFILE).strip()
    variant = environ.get("RMS_VARIANT", DEFAULT_VARIANT).strip()
    if profile == "demo":
        raise ConfigurationError(
            "RMS_PROFILE=demo is not available: the demo fixture has no RMS "
            "records. Choose small or scale."
        )
    if profile not in RMS_PROFILES:
        raise ConfigurationError(
            f"RMS_PROFILE must be one of {', '.join(RMS_PROFILES)}, got {profile!r}"
        )
    if variant not in RMS_VARIANTS:
        raise ConfigurationError(
            f"RMS_VARIANT must be one of {', '.join(RMS_VARIANTS)}, got {variant!r}"
        )
    data_dir_text = environ.get("RMS_DATA_DIR", "").strip()
    data_dir = Path(data_dir_text) if data_dir_text else DEFAULT_DATA_DIR
    return RmsFixture(
        label=f"{profile}/{variant}",
        path=data_dir / profile / variant / RECORDS_FILE,
        profile=profile,
        variant=variant,
    )
