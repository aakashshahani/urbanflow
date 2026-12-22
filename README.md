# UrbanFlow

[![CI](https://github.com/aakashshahani/urbanflow/actions/workflows/ci.yml/badge.svg)](https://github.com/aakashshahani/urbanflow/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

**[See the answers on a map: urbanflow-nyc.vercel.app](https://urbanflow-nyc.vercel.app)**. All 263 taxi zones shaded by demand at any hour of a typical weekday or weekend, the city's daily curve, and the month against the weather, every number queried from this pipeline's gold layer.

UrbanFlow is a batch data lakehouse for urban-mobility analytics. It ingests NYC taxi trips
and hourly weather, lands them as Apache Iceberg tables on object storage, models them with dbt
into a star schema, and serves the result through a Metabase dashboard and a FastAPI metrics
endpoint. The same Iceberg SQL runs two ways: for free on a local stack (an S3-compatible store, an Iceberg REST
catalog, and Trino), and on real AWS (S3, Glue, and Athena), where it ran once on July 21 2026
before I tore the stack down. The live map is a static export of the gold layer.

The data is modelled as a marketplace. The gold layer answers how demand, revenue, and trip
patterns move by zone and hour against the weather, the kind of question a pricing or supply
team asks, and that is what the dimensional model and the slowly changing zone dimension are
for.

## In plain English

New York's taxi commission publishes every yellow-cab trip: when and where it started and ended,
the distance and the fare, about three million a month. UrbanFlow is the plumbing a company would
build to turn files like that into answers it can trust. It downloads a month of trips and the
hourly weather, checks the raw data before using it, reshapes it into tables designed for
questions like "how busy is each part of the city at each hour, and does rain change that?", and
serves the answers to a dashboard, an API and a public map. Every step is automated, re-running it
never double-counts, and the whole thing is tested end to end on a real month every time the code
changes.

## Results on the Jan 2024 sample

Every number is produced by the pipeline on real NYC TLC data, not estimated:

| Result | Measured | How |
|--------|----------|-----|
| Bytes scanned for a single-day query on Athena | 4.81 MB to 0.13 MB, **about 97% fewer** | day-partitioning `fact_trips`; measured on real Athena on July 21 2026 (stack since destroyed). Locally, `scripts/measure_scan.py` shows rows read cut 97.4% (2,871,948 to 74,842) and physical bytes cut 51% (4.58 MB to 2.23 MB) |
| Duplicate trips after an incremental re-run | **0** (row count held at 2,871,948) | idempotent Iceberg `MERGE` on a deterministic `trip_key` |
| Trips ingested then modeled | 2,964,624 bronze to 2,871,948 fact | silver drops 92,620 rows (non-positive fares, zero distances, 18 rows dated outside their month); gold drops 56 trips that end before they start. A guard against exact duplicates removed none this month |
| Bad data reaching the gold layer | **blocked** | Great Expectations gate on the 2.96M bronze rows plus 20 dbt data tests and a unit test fail the DAG |

The sample is one month; the same pipeline scales to the full 100M+ row TLC history by adding
months to the ingest. The star schema serves a Metabase dashboard and a FastAPI `/metrics` endpoint.

The whole pipeline runs end to end locally (Trino over a local S3 store), and CI runs it on every
push. It also ran once on real AWS (S3 + Glue + Athena, provisioned by Terraform): on July 21 2026
I measured 25 dbt models and tests green on Athena and took the bytes-scanned figure above from
Athena's own query statistics. That stack has since been destroyed, so the Athena numbers are from
that run and CI does not re-check them.

<p align="center">
  <img src="assets/scan_reduction.png" alt="Athena bytes scanned for a one-day query, about 97% lower after day-partitioning" width="70%">
</p>

## Architecture

```mermaid
flowchart LR
    TLC[NYC TLC trips<br/>Parquet] --> ING[Airflow ingest<br/>PyArrow]
    WX[Open-Meteo<br/>weather API] --> ING
    ING --> BRONZE[(BRONZE<br/>raw Iceberg)]
    BRONZE --> SILVER[SILVER<br/>dbt: cleaned, conformed]
    SILVER --> GOLD[GOLD star schema<br/>fact_trips + dims]
    ZONE[Taxi-zone lookup<br/>dbt seed + SCD2 snapshot] --> GOLD
    GOLD --> MART[mart_zone_hourly_demand]
    GOLD --> ENGINE{Trino local<br/>Athena on AWS}
    MART --> ENGINE
    ENGINE --> BI[Metabase]
    ENGINE --> API[FastAPI /metrics]
    ENGINE --> SITE[Static site<br/>JSON export]
    GE[Great Expectations<br/>bronze gate] -.gates.-> BRONZE
    DBTT[dbt tests] -.gates.-> SILVER
    DBTT -.gates.-> GOLD
```

A longer walkthrough of the design and the cost model is in
[docs/architecture.md](docs/architecture.md).

## Dashboard

The gold marts drive a Metabase dashboard (built from code by `scripts/setup_metabase.py`):
demand by pickup zone, the daily commute curve, and trips against temperature.

<p align="center">
  <img src="assets/dashboard.png" alt="UrbanFlow Mobility dashboard in Metabase" width="100%">
</p>

## The site

`site/` is a static page (D3, no build step) hosted on Vercel. Its numbers come from the JSON in
`site/data/`, which `python -m scripts.export_site_data site/data` writes from the gold layer on
the local stack. `zones.topo.json` is the TLC taxi-zone boundaries (the `taxi_zones` shapefile
TLC publishes), converted to TopoJSON once by hand; no script in this repo produces it. A unit
test checks that the exported files agree with each other and with the fact table's 2,871,948
trips. The weekday average includes two holidays, New Year's Day and Martin Luther King Jr. Day.

## Orchestration

Airflow runs the pipeline monthly and loads the newest month the TLC has published: dynamic task mapping fans out ingestion per month for backfills,
a quality gate blocks bad data, and only then does dbt build the marts.

<p align="center">
  <img src="assets/airflow_dag.png" alt="UrbanFlow Airflow DAG" width="100%">
</p>

## Local and AWS, same Iceberg

The pipeline builds and iterates entirely on a free local stack. I stood up real AWS once with
Terraform, on July 21 2026, for a live Athena run, then tore it down. One switch,
`URBANFLOW_TARGET`, flips the backend.

| Layer | Local (free) | AWS (ran once, since torn down) |
|-------|--------------|--------------------|
| Object store | SeaweedFS (S3-compatible) | S3 |
| Iceberg catalog | Iceberg REST | Glue Data Catalog |
| Query engine | Trino | Athena |
| dbt adapter | `dbt-trino` | `dbt-athena` |
| Orchestration | Airflow (docker compose) | Airflow (docker compose), never MWAA |
| Infrastructure | not needed | Terraform, `terraform destroy` when done |

The one AWS run used serverless, pay-per-use services with tiny data and cost under two dollars
(July 21 2026). The design avoids the expensive traps on purpose: no MWAA, no Redshift, and
no VPC or NAT gateway. See the cost model in the docs.

## Quick start

```bash
cp .env.example .env
make up          # local S3 store, Iceberg REST, Trino, Postgres, Airflow
make seed        # download a sample month of trips and weather into bronze
make build       # dbt build (staging to marts) on local Trino and Iceberg
make test        # pytest, dbt tests, Great Expectations
make metabase    # fetch the Trino driver, start Metabase, build the dashboard
make demo        # the whole thing end to end on the sample slice
make down        # stop the stack
```

The stack is for local development only. Every port is bound to 127.0.0.1, the S3 store
accepts any key, Trino has no auth, and Metabase's admin password comes from `.env`.

Re-running a month is safe: ingestion replaces that month's bronze rows instead of
appending duplicates, and `fact_trips` merges on `trip_key`. To backfill through
Airflow, trigger `urbanflow_pipeline` with `{"months": ["2024-02"]}`.

To replace a month after a correction, ingest it again and name it in the build:
`dbt build --vars '{"months": ["2024-01"]}'` (the Airflow run does this for the months it loaded).
Trips the new file no longer has are deleted from `fact_trips`, then the rest are merged. Without the
variable, dbt processes new months plus the newest one it already has.

The TLC changes its files over the years: column names change case, number types change, and 2025
added a congestion fee column. Ingestion fits every month to one bronze schema. A column that is new is
left out with a warning, one that is missing is filled with nulls, and a value that does not
fit its type, or a missing column the pipeline needs, stops the load. January 2023, January and February
2024 and October 2026 have been loaded this way.

The local Iceberg REST catalog keeps its metadata in memory, so after `make down`
re-run `make seed` before `make build`.

AWS (costs money; this is how the one run on July 21 2026 was done):

```bash
make tf-apply    # provision S3, Glue, Athena
make deploy-aws  # run the pipeline once against AWS
make tf-destroy  # tear it all down
```

## Project layout

```
urbanflow/
  ingestion/       Python ingestion (TLC trips, weather API) into bronze Iceberg via PyArrow
  airflow/dags/    DAGs: a time limit, retries, dynamic task mapping, param-driven backfills
  dbt/urbanflow/   staging, marts, an SCD2 snapshot, data tests and a unit test
  quality/         the bronze quality gate (Great Expectations) that fails the pipeline
  terraform/       AWS infrastructure (S3, Glue, Athena), applied once and destroyed
  api/             FastAPI /metrics over the gold marts
  scripts/         pipeline checks, the scan benchmark, the site export, Metabase setup
  site/            the static map at urbanflow-nyc.vercel.app and its data export
  metabase/        Metabase plugin folder (the Trino driver is fetched by `make metabase`)
  trino/           Trino catalog config for the local stack
  assets/          README images
  docs/            architecture and cost notes
  tests/           pytest on ingestion, the quality gate, the API and the pipeline checks
  .github/workflows/ci.yml
```

## Design decisions

- **Iceberg over Delta.** The query engine is Athena, whose native ACID table format is Iceberg,
  with first-class Glue support, so Iceberg fits the AWS stack without friction. It was created at
  Netflix and is widely adopted. Delta solves the same problem in the Databricks world and is a
  small follow-up.
- **Athena over a managed warehouse.** For a partitioned Parquet and Iceberg workload queried
  occasionally, a serverless engine that reads files in place costs pennies and needs nothing
  running. A Redshift cluster left on would cost more in a day than this whole project.
- **Local first, on the same engine family.** Trino locally and Athena on AWS both speak the same
  Iceberg SQL, so development is free and offline, and the AWS deploy is a backend swap rather than
  a rewrite.
- **SCD Type 2 on the zone dimension.** The zone dimension is modelled as SCD Type 2 with a dbt
  snapshot, so a renamed or redrawn zone keeps its history. The TLC lookup did not change in this
  sample, so every zone has one version; CI renames one zone and checks that a second version
  opens and the old one closes.
- **Quality gates, not quality dashboards.** Great Expectations and dbt tests run inside the DAG
  and fail it before bad data reaches gold, so volume, value ranges, and key integrity are
  enforced rather than merely observed.

## Data quality

Suites and tests run as pipeline steps, not as an afterthought. The bronze gate fails when a
requested month has no rows, when the load has fewer than 1,000,000 trips (`GATE_MIN_ROWS`
overrides it), when a pickup time or zone is null, when a zone id is outside 1 to 265, when more
than 10% of fares or distances or 50% of passenger counts are blank (the TLC left 30% of them blank in
October 2026, against 5% in January 2024), or when more than 1% of fares and
distances (5% of passenger counts) fall outside sane ranges. Weather must have one row for every
hour of each month and under 1% missing temperatures. The dbt tests enforce not-null and uniqueness on every
key and referential integrity from `fact_trips` to its dimensions, and a dbt unit test pins the
silver filter (a trip with a zero, negative or infinite fare or distance never reaches silver). Records identical
in pickup and dropoff time, zones, distance, fare and passengers are treated as one trip. A failure stops the run before the gold
layer is written, so a bad load never reaches the dashboard.

## Testing

```bash
pytest -q                       # ingestion, quality gate, API and pipeline-check unit tests
cd dbt/urbanflow && dbt test    # dbt schema tests and unit tests
python -m quality.run_checks    # Great Expectations suites
```

CI (GitHub Actions) has two jobs on every push and pull request:

- **lint and unit tests**: ruff and sqlfluff (both pinned, both blocking) and pytest.
- **the whole pipeline on a real month**: the local stack (S3 store, Iceberg REST catalog, Trino)
  from the pinned compose file, January 2024's 2.96M trips and weather ingested, the bronze quality
  gate, `dbt build` with every model, snapshot, unit test and data test, then
  `scripts/check_pipeline.py` checks the claims above on the result: trip keys are unique, the
  fact holds exactly 2,871,948 trips, every silver trip is in the fact except the 56 that end
  before they start, and a one-day query reads under 5% of it (it reads 2.6%, one day's
  partition). The month's trips and weather are then re-ingested and silver, gold and the weather
  dimension rebuilt; row counts, exact sums and a trip-key checksum across bronze, silver and gold
  must match the line taken before, so a duplicate in any layer fails the build. The metrics API
  then answers from the gold layer, and a renamed zone must come out of the snapshot as a second
  version.

## Things that went wrong

- **MinIO's images disappeared.** The local stack pulled `minio/minio:latest`. When I went to pin
  it, no tag or digest would pull: MinIO had withdrawn its public images, so `make up` only worked
  on machines with an old cached copy. The store is now SeaweedFS's S3 gateway, every image is
  pinned, and CI builds the stack from scratch on every push, so a vanished image fails loudly.
- **CI had been red for six weeks.** Three unit tests needed `pyiceberg`, which the light CI
  requirements never installed. Unpinned ruff then failed the build again when a new release added
  rules. Both fixed, and the linters are pinned.
- **The README said CI ran a dbt build. It didn't.** It does now, on the full month, along with
  the checks the README makes.
- **The SQL linter reported into the void.** sqlfluff ran with `continue-on-error`, so 72 findings
  were ignored. A `.sqlfluff` now encodes the house style (aligned aliases, 120-column lines) and
  the remaining real findings, like unqualified references in the incremental filter, are fixed.
- **The scan benchmark measured the wrong operator.** `measure_scan.py` read the first
  `Input: N rows` in Trino's plan, which belongs to the final aggregation (3 rows), not the table
  scan. It now reads the scan: 74,842 rows for one day, 0% filtered after reading.
- **A backfill was skipped.** The first incremental filter used a `max(pickup_date)` high-water
  mark, which silently ignores a month older than the newest one already loaded. The filter now
  selects any month not yet in the fact, plus the newest again for late rows.
- **Null parts nulled the key.** Concatenating a null `passenger_count` in Trino yields null, which
  made some trip keys null; the key coalesces nullable parts.


## Future work

Deferred on purpose, not missing:

- A Delta Lake variant of the gold layer for Databricks and Azure targets.
- OpenLineage events into Marquez for column-level lineage, plus a published dbt docs site.
- A streaming bridge to the trip feed to complement the batch path.
- dbt model contracts on the gold tables and source freshness on bronze (an ingestion
  timestamp column would be needed first).

## License

[MIT](LICENSE)
