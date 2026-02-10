"""Resource definitions and configuration for the pipeline.

Centralizes all resource instantiation so the Dagster Definitions
object only needs to reference a single dict of resources.
"""

import dagster as dg
from dagster_aws.s3 import S3Resource
from dagster_dbt import DbtCliResource

from src.resources.atproto_resource import ATProtoResource


def get_resource_definitions(dbt_project) -> dict:
    """Build the resource dictionary for the Dagster Definitions.

    Args:
        dbt_project: The DbtProject instance pointing to the dbt project directory.

    Returns:
        Dictionary mapping resource keys to resource instances.
    """
    atproto_resource = ATProtoResource(
        login=dg.EnvVar("BSKY_LOGIN"),
        password=dg.EnvVar("BSKY_APP_PASSWORD"),
    )

    s3_resource = S3Resource(
        endpoint_url=dg.EnvVar("AWS_ENDPOINT_URL"),
        aws_access_key_id=dg.EnvVar("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=dg.EnvVar("AWS_SECRET_ACCESS_KEY"),
        region_name="auto",
    )

    dbt_resource = DbtCliResource(project_dir=dbt_project)

    return {
        "dbt": dbt_resource,
        "atproto_resource": atproto_resource,
        "s3_resource": s3_resource,
    }
