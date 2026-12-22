"""Assert the properties the README claims, against a built warehouse.

Run after `dbt build` (and again after re-running a month) to check, on real data:

  * every trip in gold.fact_trips has a unique trip_key (the MERGE grain held),
  * the fact row count equals --expect-rows when given (a re-run added nothing),
  * the fact reconciles with silver: every silver trip is in the fact except the ones
    that end before they start and exact duplicates, which collapse to one,
  * silver holds almost no exact duplicates (many would mean a month was loaded twice),
  * a one-day query reads only that day's partition (pruning works), and
  * the demand mart is populated.

Exits non-zero on the first failure, so CI fails with the reason.

    python -m scripts.check_pipeline --expect-rows 2871948

With --fingerprint it prints one line of counts, sums and a checksum across bronze,
silver and gold instead. CI saves it before re-running a month and diffs it after, so
a duplicate anywhere in the stack (not just in the fact) fails the build.
"""

from __future__ import annotations

import argparse
import sys

from scripts.measure_scan import BENCHMARK, run_explain, scan_stats


def _row(sql: str) -> tuple:
    import os

    import trino
    conn = trino.dbapi.connect(
        host=os.getenv("TRINO_HOST", "localhost"),
        port=int(os.getenv("TRINO_PORT", "8080")),
        user=os.getenv("TRINO_USER", "urbanflow"),
        catalog=os.getenv("TRINO_CATALOG", "iceberg"),
    )
    try:
        cur = conn.cursor()
        cur.execute(sql)
        return tuple(cur.fetchone())
    finally:
        conn.close()


def _scalar(sql: str):
    return _row(sql)[0]


# Sums are cast to decimal so they are exact: a double sum depends on the order the
# workers add rows up in, and would differ between two identical runs.
FINGERPRINT_SQL = {
    "bronze_trips": "select count(*) from bronze.yellow_trips",
    "bronze_weather": "select count(*) from bronze.weather_hourly",
    "silver_trips": "select count(*) from silver.stg_yellow_trips",
    "fact": ("select count(*), sum(cast(total_amount as decimal(18, 2))), "
             "sum(cast(trip_distance as decimal(18, 2))), checksum(trip_key) from gold.fact_trips"),
    "dim_weather": "select count(*) from gold.dim_weather",
}
SILVER_ROWS = "select count(*) from silver.stg_yellow_trips"
ENDS_BEFORE_START = "select count(*) from silver.stg_yellow_trips where dropoff_ts < pickup_ts"
# Rows beyond the first of each identical trip, over the attributes trip_key is made of.
# Real files hold a few: none in January 2024, one in February.
EXACT_DUPLICATES = (
    "select coalesce(sum(copies - 1), 0) from (select count(*) as copies "
    "from silver.stg_yellow_trips where dropoff_ts >= pickup_ts group by pickup_ts, dropoff_ts, "
    "pickup_zone_id, dropoff_zone_id, trip_distance, total_amount, passenger_count)")
MAX_DUPLICATE_SHARE = 1e-5


def format_fingerprint(parts: dict) -> str:
    """One stable line: name=value pairs in a fixed order, bytes as hex."""
    def show(v):
        if isinstance(v, (bytes, bytearray)):
            return v.hex()
        if isinstance(v, (tuple, list)):
            return ",".join(show(x) for x in v)
        return str(v)

    return " ".join(f"{name}={show(parts[name])}" for name in sorted(parts))


def fingerprint() -> str:
    return format_fingerprint({name: _row(sql) for name, sql in FINGERPRINT_SQL.items()})


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--expect-rows", type=int, help="exact fact_trips row count expected")
    parser.add_argument("--max-scan-share", type=float, default=0.05,
                        help="largest share of fact rows a one-day query may read")
    parser.add_argument("--fingerprint", action="store_true",
                        help="print one line of counts and checksums across the layers, and exit")
    args = parser.parse_args(argv)

    if args.fingerprint:
        print(fingerprint())
        return 0

    rows = _scalar("select count(*) from gold.fact_trips")
    keys = _scalar("select count(distinct trip_key) from gold.fact_trips")
    print(f"fact_trips: {rows:,} rows, {keys:,} distinct trip keys")
    if rows == 0 or keys != rows:
        print("FAIL: trip_key is not unique (or the fact is empty)")
        return 1
    if args.expect_rows is not None and rows != args.expect_rows:
        print(f"FAIL: expected {args.expect_rows:,} rows")
        return 1

    silver = _scalar(SILVER_ROWS)
    backwards = _scalar(ENDS_BEFORE_START)
    duplicates = _scalar(EXACT_DUPLICATES)
    print(f"silver: {silver:,} trips, {backwards:,} end before they start, {duplicates:,} exact duplicates")
    if duplicates > silver * MAX_DUPLICATE_SHARE:
        print("FAIL: too many exact duplicates in silver; was a month loaded twice?")
        return 1
    if rows != silver - backwards - duplicates:
        print(f"FAIL: the fact should hold silver minus those, {silver - backwards - duplicates:,} trips "
              "(trips were lost, or the fact still holds trips silver no longer has)")
        return 1

    stats = scan_stats(run_explain(BENCHMARK))
    if stats is None:
        print("FAIL: couldn't find the fact_trips scan in EXPLAIN ANALYZE")
        return 1
    scanned = stats["rows"]
    share = scanned / rows
    print(f"one-day query read {scanned:,} rows, {share:.1%} of the fact")
    if share > args.max_scan_share:
        print(f"FAIL: partition pruning isn't working (over {args.max_scan_share:.0%})")
        return 1

    mart = _scalar("select count(*) from gold.mart_zone_hourly_demand")
    print(f"mart_zone_hourly_demand: {mart:,} rows")
    if mart == 0:
        print("FAIL: the mart is empty")
        return 1
    print("pipeline checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
