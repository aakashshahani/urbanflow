"""Benchmark scan cost for a selective query via EXPLAIN ANALYZE.

Partition pruning is what cuts Athena's bytes-scanned bill. This runs a single-day
query against fact_trips and reports rows and physical bytes read, so the same script
quantifies the win before and after `fact_trips` is partitioned by day(pickup_ts).

Measured on the Jan 2024 sample (2.87M trips):
    unpartitioned : 2,871,948 rows read, 4.58 MB physical, 97.4% filtered after read
    day-partitioned:    74,842 rows read, 2.23 MB physical,  0.0% filtered (pruned)
    => 97.4% fewer rows scanned for a single-day query.
"""
from __future__ import annotations

import os
import re

BENCHMARK = (
    "explain analyze "
    "select count(*) c, round(sum(total_amount), 0) rev "
    "from iceberg.gold.fact_trips "
    "where pickup_date = date '2024-01-15'"
)


def run_explain(sql: str) -> str:
    import trino

    conn = trino.dbapi.connect(
        host=os.getenv("TRINO_HOST", "localhost"),
        port=int(os.getenv("TRINO_PORT", "8080")),
        user=os.getenv("TRINO_USER", "urbanflow"),
        catalog=os.getenv("TRINO_CATALOG", "iceberg"),
    )
    cur = conn.cursor()
    cur.execute(sql)
    return "\n".join(str(row[0]) for row in cur.fetchall())


def scan_stats(plan: str) -> dict | None:
    """Rows read, physical bytes and the post-read filter share for the fact_trips
    scan. Read from the table-scan operator itself: the plan's first "Input:" belongs
    to the final aggregation stage, which sees a handful of rows, not the scan."""
    m = re.search(
        r"(?:TableScan|ScanFilter\w*)\[table = [^\]]*fact_trips.*?"
        r"Input: ([\d,]+) rows.*?Filtered: ([\d.]+)%.*?Physical input: ([\d.]+\w+)",
        plan,
        re.DOTALL,
    )
    if not m:
        return None
    return {"rows": int(m.group(1).replace(",", "")), "filtered_pct": float(m.group(2)),
            "physical": m.group(3)}


def main() -> None:
    stats = scan_stats(run_explain(BENCHMARK))
    if stats is None:
        print("couldn't find the fact_trips scan in the plan")
        return
    print(f"rows scanned:   {stats['rows']:,}")
    print(f"physical input: {stats['physical']}")
    print(f"filtered after read: {stats['filtered_pct']}%  (0% means the partition pruned cleanly)")
    print("\nRun before and after partitioning fact_trips to compute the reduction.")


if __name__ == "__main__":
    main()
