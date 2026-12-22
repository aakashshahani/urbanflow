# UrbanFlow: Architecture and Decisions

## Goal
A batch lakehouse for urban-mobility analytics: orchestration, warehouse modelling and a cloud
deploy, with every headline number measured on real data. It is framed as marketplace analytics
(demand and revenue by zone and hour against the weather) so the dimensional model has a job to do.

## Data sources
| Source | Role | Why |
|--------|------|-----|
| NYC TLC yellow trip records (Parquet) | The fact table (about 3M trips a month; the full history is 100M+ rows) | Real volume, so partitioning matters |
| Open-Meteo historical weather API | Hourly weather dimension | Demand against weather is a real marketplace signal |
| TLC taxi-zone lookup (a dbt seed) | Zone dimension, modelled as SCD Type 2 | Zones can be renamed or redrawn; the snapshot keeps the history |

The published figures are from January 2024. The pipeline has also been run locally on January 2024 and
October 2026 together (7.07M trips in the fact table). Only yellow cabs are modelled; green and FHV trips have
different columns and are not ingested.

## Medallion layers
- **Bronze.** Raw Iceberg tables written by PyArrow, one load per source month. Re-running a month
  replaces it atomically, so ingestion is idempotent. Bronze is unpartitioned.
- **Silver.** `stg_yellow_trips` in dbt: typed and filtered (non-positive fares, zero distances,
  null pickup times and rows dated outside their source month are dropped). Nothing is quarantined;
  dropped rows are counted in the README.
- **Gold.** A star schema in dbt.
  - `fact_trips`, one row per trip, day-partitioned, merged incrementally on `trip_key`. Records
    identical in time, zones, distance, fare and passengers collapse to one trip here, and trips
    that end before they start are dropped.
  - `dim_date`, `dim_zone` (built from the SCD2 snapshot), `dim_weather`
  - `mart_zone_hourly_demand`, trips and revenue per zone per hour against weather

## Table format: Apache Iceberg
Athena's native ACID table format is Iceberg, with first-class Glue support (AWS S3 Tables are
Iceberg-based too), and Trino reads and writes the same tables locally. It was created at Netflix
and is widely adopted. Delta solves the same problem in the Databricks world; a Delta variant is
listed under future work.

Iceberg features the project uses:
- Hidden day partitioning on `fact_trips` (`day(pickup_ts)`), which is what prunes a one-day query
- `MERGE INTO` for idempotent incremental loads
- `on_schema_change='append_new_columns'` on the fact
- Atomic overwrite of one source month in bronze

Not built: time travel queries, compaction, partition evolution, snapshot expiry.

## Local and AWS parity
The same Iceberg SQL runs both places, and only the backend swaps.

| | Local (free) | AWS |
|-|--------------|-----|
| Object store | SeaweedFS (S3-compatible) | S3 |
| Catalog | Iceberg REST | Glue Data Catalog |
| Engine | Trino | Athena |
| dbt adapter | `dbt-trino` | `dbt-athena` |

The AWS stack ran once on July 21 2026 and has since been torn down with `terraform destroy`.

## Cost model, and why local first
Serverless plus tiny data is cheap, provided the traps are avoided:
- No MWAA (around $350 a month). Airflow runs locally in docker compose.
- No Redshift (around $180 a month if left on). Athena is serverless and pay-per-query.
- No VPC or NAT gateway (around $32 a month). S3, Athena, and Glue are API-based, so Terraform provisions none.
- Watch Athena full-table scans ($5 per TB). Partitioning plus a `LIMIT` in development keeps scans in the megabytes.
- Always `terraform destroy` afterwards.

The one AWS run (July 21 2026, stack since destroyed) came in under two dollars: storage in
pennies, a few dozen Athena queries, and the Glue catalog in the free tier.

## Orchestration (Airflow)
One DAG, `urbanflow_pipeline`, on a `@monthly` schedule that loads the newest published month (the TLC is about two months behind): a two-hour limit on the build, exponential-backoff retries,
dynamic task mapping over months, and param-driven backfills (`{"months": [...]}`). A re-run is
safe because bronze replaces the month and the fact merges on `trip_key`. Files whose columns
or types differ from the table's are fitted to it by `conform()` in `ingestion/tlc.py`. A scheduled run on 22 December 2026 found
October 2026 by itself and loaded it end to end. CI runs the DAG in the Airflow image on February 2024.

## Data quality (gates, not dashboards)
The bronze gate (Great Expectations plus plain checks) runs before dbt and fails the run: a
row-count floor, every requested month present, null and range checks on keys and values, and one
weather row per hour of each month. dbt then enforces not-null and uniqueness on keys and
referential integrity from `fact_trips` to its dimensions, and a unit test pins the silver filter.

## Serving
- Metabase dashboards on the gold marts.
- FastAPI `/metrics/zone-demand` over `mart_zone_hourly_demand`, parameterized by zone and row
  limit, served from Trino locally or Athena on AWS.
- A static site (`site/`) built from a JSON export of the gold layer.

## Future work
- OpenLineage events from Airflow and dbt, and a published dbt docs site.
- A Delta Lake variant of the gold layer.
- Iceberg maintenance: compaction and snapshot expiry.
