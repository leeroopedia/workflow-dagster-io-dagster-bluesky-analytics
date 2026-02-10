"""Dagster dbt asset definitions for Bluesky data transformation.

Wraps the dbt project as Dagster assets using DagsterDbtTranslator to
map dbt sources back to the upstream ingestion assets, maintaining
end-to-end lineage from API extraction through SQL modeling.
"""

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Optional

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets
from dagster_dbt.asset_utils import get_node

dbt_project = DbtProject(
    project_dir=Path(__file__).joinpath(
        "..", "..", "..", "dbt_project"
    ).resolve(),
    target=os.getenv("DBT_TARGET"),
)
dbt_project.prepare_if_dev()


class CustomizedDagsterDbtTranslator(DagsterDbtTranslator):
    """Maps dbt nodes to Dagster asset specs with custom grouping.

    Sources are keyed by their raw name (matching ingestion asset keys),
    while models use the default dagster-dbt key strategy. Group names
    are derived from the dbt FQN path segments.
    """

    def get_asset_spec(
        self,
        manifest: Mapping[str, Any],
        unique_id: str,
        project: Optional[DbtProject],
    ) -> dg.AssetSpec:
        dbt_resource_props = get_node(manifest, unique_id)
        asset_path = dbt_resource_props["fqn"][1:-1]
        if asset_path:
            group_name = "_".join(asset_path)
        else:
            group_name = "default"

        if dbt_resource_props["resource_type"] == "source":
            asset_key = dg.AssetKey(dbt_resource_props["name"])
        else:
            asset_key = super().get_asset_key(dbt_resource_props)

        return dg.AssetSpec(
            key=asset_key,
            group_name=group_name,
        )


@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=CustomizedDagsterDbtTranslator(),
)
def dbt_bluesky(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    """Run dbt build and stream results with row counts.

    Executes the full dbt project (models + tests) and yields
    Dagster asset materializations with row count metadata.
    """
    yield from dbt.cli(["build"], context=context).stream().fetch_row_counts()
