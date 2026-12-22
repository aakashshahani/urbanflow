"""Ingest NYC TLC trip records (public Parquet) into bronze Iceberg.

Usage:
    python -m ingestion.tlc --months 2024-01 2024-02 --dataset yellow
"""
from __future__ import annotations

import argparse
import io
import os
import sys
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion import http_utils
from ingestion.io_utils import write_bronze

TLC_BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data"
# Silver, the quality gate and dbt are built for yellow cabs only, so only yellow is
# accepted (green and FHV trips have different columns and are not modelled).
DATASETS = {"yellow"}

# The columns bronze holds, typed as in the 2024 files. Other years spell and type some of
# them differently (airport_fee, whole numbers stored as doubles) or add columns.
BRONZE_SCHEMA = pa.schema([
    ("VendorID", pa.int32()),
    ("tpep_pickup_datetime", pa.timestamp("us")),
    ("tpep_dropoff_datetime", pa.timestamp("us")),
    ("passenger_count", pa.int64()),
    ("trip_distance", pa.float64()),
    ("RatecodeID", pa.int64()),
    ("store_and_fwd_flag", pa.large_string()),
    ("PULocationID", pa.int32()),
    ("DOLocationID", pa.int32()),
    ("payment_type", pa.int64()),
    ("fare_amount", pa.float64()),
    ("extra", pa.float64()),
    ("mta_tax", pa.float64()),
    ("tip_amount", pa.float64()),
    ("tolls_amount", pa.float64()),
    ("improvement_surcharge", pa.float64()),
    ("total_amount", pa.float64()),
    ("congestion_surcharge", pa.float64()),
    ("Airport_fee", pa.float64()),
])
# TLC publishes a month about two months later.
LATEST_LOOKBACK = 6


class SchemaError(ValueError):
    """A TLC file that can't be mapped onto the bronze columns without losing data."""


def conform(table: pa.Table) -> pa.Table:
    """Map a file from any year onto BRONZE_SCHEMA.

    Names match whatever their case. Types are cast only where every value survives
    exactly. Columns bronze doesn't model are left out, and named in the log; a missing
    column is an error, because nulls in its place would look like real data."""
    by_name = {name.lower(): name for name in table.column_names}
    wanted = {field.name.lower() for field in BRONZE_SCHEMA}
    missing = sorted(wanted - by_name.keys())
    if missing:
        raise SchemaError(f"the file has no {', '.join(missing)}")
    extra = sorted(by_name[n] for n in by_name.keys() - wanted)
    if extra:
        print(f"    not loaded, bronze has no such column: {', '.join(extra)}", flush=True)
    columns = []
    for field in BRONZE_SCHEMA:
        column = table.column(by_name[field.name.lower()])
        try:
            columns.append(column.cast(field.type))
        except pa.ArrowInvalid as e:
            raise SchemaError(f"{field.name}: {column.type} does not fit {field.type}: {e}") from e
    return pa.table(columns, schema=BRONZE_SCHEMA)


def _url(dataset: str, month: str) -> str:
    return f"{TLC_BASE}/{dataset}_tripdata_{month}.parquet"


def fetch_month(dataset: str, month: str) -> pa.Table:
    """Download one month of trip data as a PyArrow table."""
    url = _url(dataset, month)
    print(f"  fetching {url}", flush=True)
    resp = http_utils.get(url, timeout=120)
    table = conform(pq.read_table(io.BytesIO(resp.content)))
    # Stamp lineage columns so bronze rows are traceable to their source partition.
    # pa.repeat builds the column natively — no multi-million-element Python list.
    n = table.num_rows
    table = table.append_column("_source_dataset", pa.repeat(pa.scalar(dataset, pa.string()), n))
    table = table.append_column("_source_month", pa.repeat(pa.scalar(month, pa.string()), n))
    print(f"    {n:,} rows", flush=True)
    return table


def latest_published(dataset: str = "yellow", today: date | None = None) -> str:
    """The newest month TLC has published, as YYYY-MM."""
    today = today or date.today()
    tried = []
    for back in range(1, LATEST_LOOKBACK + 1):
        index = today.year * 12 + today.month - 1 - back
        month = f"{index // 12}-{index % 12 + 1:02d}"
        if http_utils.exists(_url(dataset, month)):
            return month
        tried.append(month)
    raise RuntimeError(f"TLC has published none of {tried[-1]} to {tried[0]}")


def ingest(dataset: str, months: list[str]) -> None:
    if dataset not in DATASETS:
        raise SystemExit(f"unknown dataset {dataset!r}; choose from {sorted(DATASETS)}")
    for month in months:
        table = fetch_month(dataset, month)
        # replace_month: re-running a month replaces it instead of duplicating it
        identifier = write_bronze(f"{dataset}_trips", table, replace_month=month)
        print(f"  -> wrote {identifier} (month {month} replaced)", flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ingest NYC TLC trips into bronze Iceberg")
    parser.add_argument("--dataset", default=os.getenv("TLC_DATASET", "yellow"))
    parser.add_argument(
        "--months",
        nargs="+",
        type=http_utils.month,
        default=[os.getenv("TLC_MONTHS", "2024-01")],
        help="one or more YYYY-MM values",
    )
    args = parser.parse_args(argv)
    ingest(args.dataset, args.months)
    return 0


if __name__ == "__main__":
    sys.exit(main())
