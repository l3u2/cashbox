r"""Run the AmazingData local gateway.

Commands:
    .\.venv\Scripts\python.exe -m amazingdata_service serve
    .\.venv\Scripts\python.exe -m amazingdata_service serve --port 8000
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence

import uvicorn

from amazingdata_service.core.config import Settings


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the AmazingData local gateway.")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve", help="Start the local gateway.")
    serve.add_argument(
        "--port",
        type=int,
        default=Settings().http_port,
        help="Local TCP port (default: %(default)s).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    """Parse command-line arguments and start the localhost-only gateway."""

    arguments = _parser().parse_args(argv)
    if arguments.command == "serve":
        uvicorn.run(
            "amazingdata_service.main:create_app",
            host="127.0.0.1",
            port=arguments.port,
            workers=1,
        )


if __name__ == "__main__":
    main()
