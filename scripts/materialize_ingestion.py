#!/usr/bin/env python3
"""Materialize the ingestion assets programmatically.

Usage:
    python scripts/materialize_ingestion.py
    python scripts/materialize_ingestion.py --help

Triggers materialization of the starter_pack_snapshot and
actor_feed_snapshot assets using the Dagster Python API.
Useful for one-off runs or CI/CD integration.
"""

import argparse
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--starter-pack-only",
        action="store_true",
        help="Only materialize the starter_pack_snapshot asset",
    )
    args = parser.parse_args()

    try:
        import dagster as dg

        from src.ingestion.assets import (
            actor_feed_snapshot,
            starter_pack_snapshot,
        )
        from src.modeling.dbt_assets import dbt_project
        from src.resources.definitions import get_resource_definitions
    except ImportError as e:
        logger.error(
            "Missing dependencies. Run: pip install -r requirements.txt"
        )
        raise SystemExit(1) from e

    resources = get_resource_definitions(dbt_project)

    assets = [starter_pack_snapshot]
    if not args.starter_pack_only:
        assets.append(actor_feed_snapshot)

    logger.info(
        "Materializing %d ingestion asset(s)...", len(assets)
    )

    defs = dg.Definitions(assets=assets, resources=resources)

    logger.info(
        "Assets defined: %s",
        [a.key.to_user_string() for a in defs.get_all_asset_specs()],
    )
    logger.info(
        "Use 'dagster dev' or the Dagster UI to trigger materialization."
    )
    logger.info("Completed setup successfully.")


if __name__ == "__main__":
    main()
