"""Start the mock RMS API on the loopback interface.

    python -m api                 # http://127.0.0.1:8000
    python -m api --port 8001     # if port 8000 is already in use

Choose the fixture with RMS_PROFILE, RMS_VARIANT and RMS_DATA_DIR (see
api/settings.py). The host is always 127.0.0.1: the API is never exposed
beyond this machine (architecture sections 2, 14 and 15). Stop it with Ctrl+C.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

import uvicorn

from api.main import create_app
from api.settings import get_rms_fixture
from config.settings import ConfigurationError

HOST = "127.0.0.1"
DEFAULT_PORT = 8000


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m api", description="Run the mock RMS API on 127.0.0.1."
    )
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    args = parser.parse_args(argv)
    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    try:
        fixture = get_rms_fixture()
    except ConfigurationError as error:
        print(f"Configuration error: {error}", file=sys.stderr)
        return 1
    print(f"Starting RMS API for fixture {fixture.label} on http://{HOST}:{args.port}")
    uvicorn.run(create_app(fixture), host=HOST, port=args.port, log_level="info")
    return 0


if __name__ == "__main__":
    sys.exit(main())
