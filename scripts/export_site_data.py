"""Export the gold layer's answers as small JSON files for the static site.

Run after `dbt build`. Every number on the site comes from these queries against
the warehouse, nothing is typed in by hand.

    python -m scripts.export_site_data site/data
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path


def _rows(sql: str) -> list[dict]:
    import trino
    conn = trino.dbapi.connect(
        host=os.getenv("TRINO_HOST", "localhost"),
        port=int(os.getenv("TRINO_PORT", "8080")),
        user=os.getenv("TRINO_USER", "urbanflow"),
        catalog=os.getenv("TRINO_CATALOG", "iceberg"),
        schema="gold",
    )
    try:
        cur = conn.cursor()
        cur.execute(sql)
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]
    finally:
        conn.close()


# Average trips per hour for each zone, by hour of day, weekdays vs weekends.
# Averaged over the days of each kind in the month, so the two are comparable.
ZONE_HOURS = """
with days as (
    select is_weekend, count(*) as n_days from dim_date group by 1
),
per_zone as (
    select
        f.pickup_zone_id                         as zone_id,
        hour(f.pickup_ts)                        as hour,
        d.is_weekend,
        count(*)                                 as trips,
        sum(f.total_amount)                      as revenue
    from fact_trips as f
    inner join dim_date as d on f.pickup_date_key = d.date_key
    group by 1, 2, 3
)
select
    p.zone_id, p.hour, p.is_weekend,
    round(p.trips * 1.0 / days.n_days, 2)        as trips_per_day,
    round(p.revenue / p.trips, 2)                as avg_fare
from per_zone as p
inner join days on p.is_weekend = days.is_weekend
order by 1, 3, 2
"""

ZONES = """
select z.zone_id, z.zone_name, z.borough, z.service_zone, count(f.trip_key) as trips
from dim_zone as z
left join fact_trips as f on f.pickup_zone_id = z.zone_id
where z.is_current
group by 1, 2, 3, 4
order by 5 desc
"""

# Citywide trips in each hour of the month, with that hour's weather.
CITY_HOURS = """
select
    cast(h.pickup_hour as varchar)               as hour,
    sum(h.trip_count)                            as trips,
    max(h.temperature_2m)                        as temp_c,
    max(h.precipitation)                         as precip_mm
from mart_zone_hourly_demand as h
group by 1
order by 1
"""

TOTALS = """
select
    count(*)                                     as trips,
    round(sum(total_amount), 0)                  as revenue,
    round(avg(trip_distance), 2)                 as avg_miles,
    round(avg(trip_minutes), 1)                  as avg_minutes,
    count(distinct pickup_zone_id)               as zones,
    min(pickup_date)                             as first_day,
    max(pickup_date)                             as last_day
from fact_trips
"""


def _compact_zone_hours(rows: list[dict]) -> dict:
    """{zone_id: {"wd": [24 hourly averages], "we": [24]}}: a tenth of the size of
    one object per row, and the shape the map reads directly."""
    zones: dict[str, dict[str, list[float]]] = {}
    for r in rows:
        z = zones.setdefault(str(r["zone_id"]), {"wd": [0.0] * 24, "we": [0.0] * 24})
        z["we" if r["is_weekend"] else "wd"][r["hour"]] = r["trips_per_day"]
    return zones


def main(out_dir: str) -> int:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    exports = {
        "zone_hours.json": ZONE_HOURS,
        "zones.json": ZONES,
        "city_hours.json": CITY_HOURS,
        "totals.json": TOTALS,
    }
    for name, sql in exports.items():
        rows = _rows(sql)
        for row in rows:
            for k, v in row.items():
                if hasattr(v, "isoformat"):
                    row[k] = v.isoformat()
                elif v is not None and type(v).__name__ == "Decimal":
                    row[k] = float(v)
        payload = _compact_zone_hours(rows) if name == "zone_hours.json" else rows
        (out / name).write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
        print(f"{name}: {len(rows):,} rows")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "site/data"))
