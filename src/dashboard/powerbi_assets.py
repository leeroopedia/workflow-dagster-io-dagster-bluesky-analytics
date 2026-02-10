"""Power BI asset definitions for dashboard lineage tracking.

Connects the dbt-modeled data to Power BI dashboards, maintaining
full lineage from Bluesky API ingestion through transformation to
visualization. Uses a custom translator to map Power BI table
dependencies back to dbt model asset keys.
"""

import dagster as dg
from dagster_powerbi import (
    DagsterPowerBITranslator,
    PowerBIServicePrincipal,
    PowerBIWorkspace,
    load_powerbi_asset_specs,
)
from dagster_powerbi.translator import PowerBITranslatorData

power_bi_workspace = PowerBIWorkspace(
    credentials=PowerBIServicePrincipal(
        client_id=dg.EnvVar("AZURE_POWERBI_CLIENT_ID"),
        client_secret=dg.EnvVar("AZURE_POWERBI_CLIENT_SECRET"),
        tenant_id=dg.EnvVar("AZURE_POWERBI_TENANT_ID"),
    ),
    workspace_id=dg.EnvVar("AZURE_POWERBI_WORKSPACE_ID"),
)


class CustomDagsterPowerBITranslator(DagsterPowerBITranslator):
    """Custom Power BI translator that maps table deps to dbt model asset keys.

    Groups all Power BI assets under 'reporting' and wires up
    semantic model dependencies from Power BI table names to the
    corresponding dbt model Dagster asset keys.
    """

    def get_report_spec(self, data: PowerBITranslatorData) -> dg.AssetSpec:
        return (
            super()
            .get_report_spec(data)
            .replace_attributes(group_name="reporting")
        )

    def get_semantic_model_spec(
        self, data: PowerBITranslatorData
    ) -> dg.AssetSpec:
        upstream_table_deps = [
            dg.AssetKey(table.get("name"))
            for table in data.properties.get("tables", [])
        ]
        return (
            super()
            .get_semantic_model_spec(data)
            .replace_attributes(
                group_name="reporting",
                deps=upstream_table_deps,
            )
        )


power_bi_specs = load_powerbi_asset_specs(
    power_bi_workspace,
    dagster_powerbi_translator=CustomDagsterPowerBITranslator(),
)
