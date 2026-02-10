"""Dagster Definitions entry point for the Bluesky Analytics pipeline.

This is the top-level file that Dagster discovers when running `dagster dev`.
It combines all assets, resources, and configurations from the pipeline layers:
  - Ingestion (Bluesky API -> S3/R2)
  - Modeling (dbt -> DuckDB)
  - Dashboard (Power BI)
"""

import dagster as dg

from src.ingestion.assets import (
    actor_feed_snapshot,
    atproto_did_dynamic_partition,
    starter_pack_snapshot,
)
from src.modeling.dbt_assets import dbt_bluesky, dbt_project
from src.resources.definitions import get_resource_definitions

defs = dg.Definitions(
    assets=[starter_pack_snapshot, actor_feed_snapshot, dbt_bluesky],
    resources=get_resource_definitions(dbt_project),
)
