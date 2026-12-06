"""Assert the properties the README claims, against a built warehouse.

Run after `dbt build` (and again after re-running a month) to check, on real data:

  * every trip in gold.fact_trips has a unique trip_key (the MERGE grain held),
  * the fact row count equals --expect-rows when given (a re-run added nothing),
  * a one-day query reads only that day's partition (pruning works), and
  * the demand mart is populated.

Exits non-zero on the first failure, so CI fails with the reason.

    python -m scripts.check_pipeline --expect-rows 2871948
"""

from __future__ import annotations

import argparse
import sys

from scripts.measure_scan import BENCHMARK, run_explain, scan_stats


def _scalar(sql: str):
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
        return cur.fetchone()[0]
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--expect-rows", type=int, help="exact fact_trips row count expected")
    parser.add_argument("--max-scan-share", type=float, default=0.05,
                        help="largest share of fact rows a one-day query may read")
    args = parser.parse_args(argv)

    rows = _scalar("select count(*) from gold.fact_trips")
    keys = _scalar("select count(distinct trip_key) from gold.fact_trips")
    print(f"fact_trips: {rows:,} rows, {keys:,} distinct trip keys")
    if rows == 0 or keys != rows:
        print("FAIL: trip_key is not unique (or the fact is empty)")
        return 1
    if args.expect_rows is not None and rows != args.expect_rows:
        print(f"FAIL: expected {args.expect_rows:,} rows")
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
