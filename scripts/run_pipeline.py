#!/usr/bin/env python3
"""Launch the Dagster webserver for the Bluesky Analytics pipeline.

Usage:
    python scripts/run_pipeline.py
    python scripts/run_pipeline.py --port 3000
    python scripts/run_pipeline.py --help

This starts the Dagster webserver UI where you can trigger
materializations, view lineage, and monitor the pipeline.
"""

import argparse
import logging
import subprocess
import sys
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--port",
        type=int,
        default=3000,
        help="Port for the Dagster webserver (default: 3000)",
    )
    parser.add_argument(
        "--host",
        type=str,
        default="127.0.0.1",
        help="Host to bind the webserver to (default: 127.0.0.1)",
    )
    args = parser.parse_args()

    logger.info("Starting Dagster webserver for Bluesky Analytics pipeline")
    logger.info("Dagster UI will be available at http://%s:%d", args.host, args.port)

    cmd = [
        sys.executable,
        "-m",
        "dagster",
        "dev",
        "-h",
        args.host,
        "-p",
        str(args.port),
    ]

    subprocess.run(cmd, cwd=str(PROJECT_ROOT), check=True)


if __name__ == "__main__":
    main()
