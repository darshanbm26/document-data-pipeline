"""RMS fixture selection and the ``python -m api`` entry point.

No server is started: uvicorn.run is replaced by a recorder.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

import api.__main__ as api_main
from api.settings import DEFAULT_DATA_DIR, get_rms_fixture
from config.settings import ConfigurationError


def test_default_fixture_is_small_clean() -> None:
    fixture = get_rms_fixture({})
    assert fixture.label == "small/clean"
    assert (
        fixture.path == DEFAULT_DATA_DIR / "small" / "clean" / "rms" / "records.jsonl"
    )


@pytest.mark.parametrize(
    ("profile", "variant"),
    [("small", "clean"), ("small", "faulty"), ("scale", "clean"), ("scale", "faulty")],
)
def test_allowlisted_fixtures(tmp_path: Path, profile: str, variant: str) -> None:
    fixture = get_rms_fixture(
        {"RMS_PROFILE": profile, "RMS_VARIANT": variant, "RMS_DATA_DIR": str(tmp_path)}
    )
    assert fixture.label == f"{profile}/{variant}"
    assert fixture.path == tmp_path / profile / variant / "rms" / "records.jsonl"
    # The identity that /health reports comes from the same allowlisted values.
    assert (fixture.profile, fixture.variant) == (profile, variant)


def test_demo_profile_is_refused_not_substituted() -> None:
    with pytest.raises(ConfigurationError, match="demo fixture has no RMS"):
        get_rms_fixture({"RMS_PROFILE": "demo"})


@pytest.mark.parametrize(
    "environ",
    [
        {"RMS_PROFILE": "../../etc"},
        {"RMS_PROFILE": "tiny"},
        {"RMS_VARIANT": "test_extracts"},
        {"RMS_VARIANT": "../clean"},
    ],
)
def test_unknown_profile_or_variant_is_refused(environ: dict[str, str]) -> None:
    with pytest.raises(ConfigurationError):
        get_rms_fixture(environ)


@pytest.fixture
def recorded_runs(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    runs: list[dict[str, Any]] = []

    def fake_run(app: Any, **kwargs: Any) -> None:
        runs.append(kwargs)

    monkeypatch.setattr(api_main.uvicorn, "run", fake_run)
    for key in ("RMS_PROFILE", "RMS_VARIANT", "RMS_DATA_DIR"):
        monkeypatch.delenv(key, raising=False)
    return runs


def test_entry_point_binds_loopback_port_8000(
    recorded_runs: list[dict[str, Any]],
) -> None:
    assert api_main.main([]) == 0
    assert recorded_runs == [{"host": "127.0.0.1", "port": 8000, "log_level": "info"}]


def test_entry_point_accepts_another_port(recorded_runs: list[dict[str, Any]]) -> None:
    assert api_main.main(["--port", "8001"]) == 0
    assert recorded_runs[0]["host"] == "127.0.0.1"
    assert recorded_runs[0]["port"] == 8001


def test_entry_point_refuses_demo_without_starting(
    recorded_runs: list[dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("RMS_PROFILE", "demo")
    assert api_main.main([]) == 1
    assert recorded_runs == []
    assert "no RMS records" in capsys.readouterr().err


@pytest.mark.parametrize("port", ["0", "70000", "http"])
def test_entry_point_rejects_invalid_ports(
    recorded_runs: list[dict[str, Any]], port: str
) -> None:
    with pytest.raises(SystemExit):
        api_main.main(["--port", port])
    assert recorded_runs == []
