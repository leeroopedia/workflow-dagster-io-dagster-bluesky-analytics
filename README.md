# Bluesky Analytics Pipeline

> End-to-end social media analytics pipeline that ingests Bluesky posts, transforms data with dbt, and presents results in Power BI dashboards -- all orchestrated by Dagster.

## Overview

### What is this?

A production-ready data pipeline that collects social media data from the Bluesky decentralized network, models it into analytics-ready tables using dbt and DuckDB, and connects the output to Power BI for business intelligence dashboards. Dagster orchestrates every step and maintains full data lineage from API extraction to dashboard visualization.

### Why use this?

Building analytics on social media data typically involves stitching together API scripts, SQL transformations, and dashboard tools with no shared context between them. When something breaks, there is no visibility into which stage failed or what data is stale. This pipeline solves that by unifying ingestion, transformation, and reporting in a single framework with:

- Automatic rate limit handling for the Bluesky API
- Full data lineage from API call to dashboard chart
- Incremental daily scheduling with dynamic partitioning per user
- Concurrency controls to prevent API throttling

### When to use this?

Use this pipeline when you need to:
- Monitor a community of Bluesky users over time
- Track engagement metrics (likes, replies, quotes) across posts
- Build dashboards showing trending content and active authors
- Analyze external link sharing patterns in a social network

**Example use cases:**
- Track engagement for a data community starter pack on Bluesky
- Build daily reports of top-performing posts by engagement score
- Monitor posting activity trends and author participation over time
- Analyze which external content (GitHub, YouTube, blogs) gets shared most

---

## Quick Start

### Prerequisites

- Python 3.10+
- A [Bluesky account](https://bsky.app) with an [app password](https://bsky.app/settings/app-passwords)
- An S3-compatible storage bucket (e.g., [Cloudflare R2](https://developers.cloudflare.com/r2/))
- (Optional) A [Power BI workspace](https://powerbi.microsoft.com/) for dashboard integration

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-dagster-io-dagster-bluesky-analytics.git
cd workflow-dagster-io-dagster-bluesky-analytics
pip install -r requirements.txt
```

### Configuration

Copy the example environment file and fill in your credentials:

```bash
cp config/.env.example .env
```

Required environment variables:

| Variable | Description |
|----------|-------------|
| `BSKY_LOGIN` | Your Bluesky handle (e.g., `user.bsky.social`) |
| `BSKY_APP_PASSWORD` | Bluesky app password |
| `AWS_ENDPOINT_URL` | S3-compatible endpoint (e.g., R2 URL) |
| `AWS_ACCESS_KEY_ID` | S3 access key |
| `AWS_SECRET_ACCESS_KEY` | S3 secret key |
| `AWS_BUCKET_NAME` | Bucket name (default: `dagster-demo`) |

### Basic Usage

```bash
# Start the Dagster development server
dagster dev

# Or use the script with custom port
python scripts/run_pipeline.py --port 3000
```

Then open http://127.0.0.1:3000 to access the Dagster UI where you can trigger asset materializations.

---

## Project Structure

```
workflow-dagster-io-dagster-bluesky-analytics/
├── README.md
├── requirements.txt
├── definitions.py              # Dagster entry point
├── .gitignore
├── config/
│   ├── dagster.yaml            # Dagster instance config (concurrency)
│   └── .env.example            # Environment variable template
├── src/
│   ├── __init__.py
│   ├── resources/              # Dagster resources (API clients, storage)
│   │   ├── __init__.py
│   │   ├── atproto_resource.py # Custom Bluesky API resource
│   │   └── definitions.py     # Resource factory
│   ├── ingestion/              # Data extraction from Bluesky
│   │   ├── __init__.py
│   │   └── assets.py          # Ingestion assets (starter pack + feeds)
│   ├── modeling/               # dbt transformation layer
│   │   ├── __init__.py
│   │   └── dbt_assets.py      # Dagster-dbt asset definitions
│   ├── dashboard/              # Power BI integration
│   │   ├── __init__.py
│   │   └── powerbi_assets.py  # Power BI asset specs
│   └── utils/
│       └── __init__.py
├── dbt_project/                # dbt SQL transformation project
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── sources.yml         # R2 bucket source definitions
│       ├── staging/            # Raw data staging models
│       │   ├── schema.yml
│       │   ├── stg_profiles.sql
│       │   └── stg_feed_snapshots.sql
│       └── analysis/           # Analytics mart models
│           ├── schema.yml
│           ├── latest_feed.sql
│           ├── all_profiles.sql
│           ├── top_daily_posts.sql
│           ├── activity_over_time.sql
│           ├── top_external_links.sql
│           └── calendar.sql
├── scripts/
│   ├── run_pipeline.py         # Start Dagster webserver
│   └── materialize_ingestion.py # Programmatic materialization
└── tests/
    ├── __init__.py
    └── test_resources.py       # Unit tests for resources
```

**Why this structure?** The pipeline has three distinct layers -- ingestion, transformation, and reporting -- each with different technologies (Python API client, dbt SQL, Power BI). Separating them into `src/ingestion/`, `src/modeling/`, and `src/dashboard/` mirrors the data flow and lets each layer evolve independently. The `dbt_project/` directory follows dbt conventions (staging + analysis models) so dbt practitioners can navigate it immediately.

---

## Configuration

### Dagster Instance

The `config/dagster.yaml` sets concurrency controls:

```yaml
concurrency:
  default_op_concurrency_limit: 1
```

This ensures only one feed ingestion runs at a time, preventing Bluesky API rate limit violations.

### dbt Profiles

The `dbt_project/profiles.yml` defines two targets:

| Target | Database | Use Case |
|--------|----------|----------|
| `dev` | Local DuckDB file (`local.duckdb`) | Local development |
| `prod` | MotherDuck (`md:bluesky`) | Production deployment |

Set the target via environment variable:

```bash
export DBT_TARGET=dev  # or prod
```

### Key Parameters

| Parameter | Location | Description | Default |
|-----------|----------|-------------|---------|
| Starter pack URI | `src/ingestion/assets.py` | AT URI of the Bluesky starter pack to track | Data People pack |
| Cron schedule | `src/ingestion/assets.py` | How often to snapshot the starter pack | `0 0 * * *` (midnight) |
| Retry attempts | `src/resources/atproto_resource.py` | Max retries on rate limit | `5` |
| Retry wait | `src/resources/atproto_resource.py` | Seconds between retries | `150` (2.5 min) |
| Engagement weights | `dbt_project/models/analysis/top_daily_posts.sql` | Scoring formula | likes 0.2, quotes 0.4, replies 0.4 |
| Bucket name | `src/ingestion/assets.py` | S3/R2 bucket | `dagster-demo` |

---

## Detailed Usage

### Step-by-Step Guide

#### 1. Ingest Bluesky Data

The pipeline starts with two ingestion assets:

- **`starter_pack_snapshot`**: Fetches all members of a Bluesky starter pack. Runs on a daily cron schedule. Each member's DID is registered as a dynamic partition.
- **`actor_feed_snapshot`**: Fetches the complete feed for each member. Runs eagerly after the starter pack snapshot. One partition per member, executed sequentially (concurrency limit = 1).

Data is stored as NDJSON in your S3-compatible bucket:
```
atproto_starter_pack_snapshot/{date}/{hour}/{minute}/{uri}.json
atproto_actor_feed_snapshot/{date}/{hour}/{minute}/{did}.json
```

#### 2. Transform with dbt

The dbt layer reads NDJSON directly from R2 using DuckDB's `read_ndjson_objects` function:

- **Staging models**: `stg_profiles`, `stg_feed_snapshots` -- minimal transformations of raw data
- **Analysis models**:
  - `latest_feed` -- most recent posts per author with engagement metrics
  - `all_profiles` -- profile data with aggregated engagement scores and percentile rankings
  - `top_daily_posts` -- top 10 posts per day ranked by engagement score
  - `activity_over_time` -- daily aggregates (posts, likes, comments, quotes)
  - `top_external_links` -- shared external content categorized by type
  - `calendar` -- date dimension table for BI tool joins

#### 3. Rate Limiting

The pipeline handles Bluesky's rate limits (30 sessions/5min, 300/day) through:
- **Session caching**: The AT Protocol session is cached to disk and reused
- **Tenacity retries**: Feed fetching retries up to 5 times with 2.5-minute backoff
- **Dagster concurrency**: Op-level concurrency keys ensure sequential execution

#### 4. Dashboard (Optional)

If Power BI is configured, the pipeline creates asset specs for reports and semantic models with full lineage back to dbt models.

### Running dbt Independently

```bash
cd dbt_project
dbt run --target dev
dbt test
```

---

## Development

### Running Tests

```bash
pytest tests/
```

### Adding a New Starter Pack

Edit the `partition_keys` list in `src/ingestion/assets.py`:

```python
partitions_def=dg.StaticPartitionsDefinition(
    partition_keys=[
        "at://did:plc:lc5jzrr425fyah724df3z5ik/app.bsky.graph.starterpack/3l7cddlz5ja24",
        "at://did:plc:YOUR_NEW_PACK_URI",  # Add new pack here
    ]
),
```

### Adding New dbt Models

1. Create a SQL file in `dbt_project/models/analysis/`
2. Reference upstream models with `{{ ref("latest_feed") }}`
3. Add schema documentation in `dbt_project/models/analysis/schema.yml`
4. The model automatically appears as a Dagster asset

---

## Architecture

```
Bluesky API ──► ATProtoResource ──► S3/R2 (NDJSON)
                                        │
                                        ▼
                                   DuckDB + dbt
                                        │
                              ┌─────────┼─────────┐
                              ▼         ▼         ▼
                         stg_profiles  stg_feed_snapshots
                              │         │
                              ▼         ▼
                         all_profiles  latest_feed ──► activity_over_time
                                        │              top_daily_posts
                                        │              top_external_links
                                        │              calendar
                                        ▼
                                    Power BI
```

---

## References

- [Dagster Bluesky Analytics Example](https://docs.dagster.io/examples/full-pipelines/bluesky) -- Original documentation
- [Dagster Documentation](https://docs.dagster.io) -- Framework docs
- [Bluesky AT Protocol](https://docs.bsky.app/docs/advanced-guides/atproto) -- API reference
- [dbt Documentation](https://docs.getdbt.com) -- dbt transformation framework
- [DuckDB](https://duckdb.org) -- Analytical query engine
- [dagster-io/dagster](https://github.com/dagster-io/dagster) -- Source repository

---

## License

This project is provided as an example implementation. See the [Dagster repository](https://github.com/dagster-io/dagster) for license details.
