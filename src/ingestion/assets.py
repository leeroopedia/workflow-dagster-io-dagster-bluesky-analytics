"""Dagster assets for ingesting Bluesky social media data.

Defines two ingestion assets:
- starter_pack_snapshot: Extracts members from a Bluesky starter pack (daily).
- actor_feed_snapshot: Extracts the full feed for each starter pack member
  (eagerly triggered after starter_pack_snapshot, one partition per member).

Data is stored as NDJSON in an S3-compatible bucket (Cloudflare R2).
"""

import os
from datetime import datetime

import dagster as dg
from dagster_aws.s3 import S3Resource

from src.resources.atproto_resource import (
    ATProtoResource,
    get_all_feed_items,
    get_all_starter_pack_members,
)

AWS_BUCKET_NAME = os.environ.get("AWS_BUCKET_NAME", "dagster-demo")

# Dynamic partition: one partition per Bluesky actor (DID)
atproto_did_dynamic_partition = dg.DynamicPartitionsDefinition(
    name="atproto_did_dynamic_partition"
)


@dg.asset(
    partitions_def=dg.StaticPartitionsDefinition(
        partition_keys=[
            # Data People starter pack
            "at://did:plc:lc5jzrr425fyah724df3z5ik/app.bsky.graph.starterpack/3l7cddlz5ja24",
        ]
    ),
    automation_condition=dg.AutomationCondition.on_cron("0 0 * * *"),
    kinds={"python"},
    group_name="ingestion",
)
def starter_pack_snapshot(
    context: dg.AssetExecutionContext,
    atproto_resource: ATProtoResource,
    s3_resource: S3Resource,
) -> dg.MaterializeResult:
    """Snapshot of members in a Bluesky starter pack.

    Extracts all members from the configured starter pack, writes the
    data as NDJSON to S3/R2, and registers each member DID as a
    dynamic partition for downstream feed ingestion.

    Args:
        context: Dagster asset execution context.
        atproto_resource: Custom resource for Bluesky API access.
        s3_resource: S3-compatible storage resource (e.g., Cloudflare R2).

    Returns:
        MaterializeResult with member count and storage path metadata.
    """
    atproto_client = atproto_resource.get_client()
    starter_pack_uri = context.partition_key

    list_items = get_all_starter_pack_members(atproto_client, starter_pack_uri)

    _bytes = os.linesep.join(
        [member.model_dump_json() for member in list_items]
    ).encode("utf-8")

    datetime_now = datetime.now()
    object_key = "/".join(
        (
            "atproto_starter_pack_snapshot",
            datetime_now.strftime("%Y-%m-%d"),
            datetime_now.strftime("%H"),
            datetime_now.strftime("%M"),
            f"{starter_pack_uri}.json",
        )
    )

    s3_resource.get_client().put_object(
        Body=_bytes, Bucket=AWS_BUCKET_NAME, Key=object_key
    )

    # Register each member as a dynamic partition for feed ingestion
    context.instance.add_dynamic_partitions(
        partitions_def_name="atproto_did_dynamic_partition",
        partition_keys=[item.subject.did for item in list_items],
    )

    return dg.MaterializeResult(
        metadata={
            "len_members": len(list_items),
            "s3_object_key": object_key,
        }
    )


@dg.asset(
    partitions_def=atproto_did_dynamic_partition,
    deps=[
        dg.AssetDep(
            starter_pack_snapshot,
            partition_mapping=dg.AllPartitionMapping(),
        )
    ],
    automation_condition=dg.AutomationCondition.eager(),
    kinds={"python"},
    group_name="ingestion",
    op_tags={"dagster/concurrency_key": "ingestion"},
)
def actor_feed_snapshot(
    context: dg.AssetExecutionContext,
    atproto_resource: ATProtoResource,
    s3_resource: S3Resource,
) -> dg.MaterializeResult:
    """Snapshot of a Bluesky user's full feed.

    Fetches the complete author feed for a single actor (identified by
    DID from the dynamic partition) and stores it as NDJSON in S3/R2.
    Concurrency is limited to 1 to respect Bluesky API rate limits.

    Args:
        context: Dagster asset execution context.
        atproto_resource: Custom resource for Bluesky API access.
        s3_resource: S3-compatible storage resource.

    Returns:
        MaterializeResult with feed item count and storage path metadata.
    """
    client = atproto_resource.get_client()
    actor_did = context.partition_key

    items = get_all_feed_items(client, actor_did)

    datetime_now = datetime.now()
    object_key = "/".join(
        (
            "atproto_actor_feed_snapshot",
            datetime_now.strftime("%Y-%m-%d"),
            datetime_now.strftime("%H"),
            datetime_now.strftime("%M"),
            f"{actor_did}.json",
        )
    )

    _bytes = os.linesep.join(
        [item.model_dump_json() for item in items]
    ).encode("utf-8")

    s3_resource.get_client().put_object(
        Body=_bytes, Bucket=AWS_BUCKET_NAME, Key=object_key
    )

    return dg.MaterializeResult(
        metadata={
            "len_feed_items": len(items),
            "s3_object_key": object_key,
        }
    )
