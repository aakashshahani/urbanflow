"""Run the bronze-layer quality gates. Raises (fails the DAG) on any violation.

Reads the bronze Iceberg trips table, checks it exists and has every requested month,
then runs the Great Expectations suite in quality/expectations/ over the rows. The
weather table is checked too: one row per hour of each month and almost no missing
temperatures. Any failure raises before dbt builds the gold layer, so a bad load never
reaches the marts.

Only the months just loaded are scanned (when given), and only the columns the
suite checks, so the gate's cost stays flat as bronze accumulates history.
"""
from __future__ import annotations

import argparse
import calendar
import sys

from pyiceberg.expressions import In

from ingestion.config import BRONZE_NAMESPACE, load_catalog
from quality.expectations.trip_suite import CHECKED_COLUMNS, assert_valid

WEATHER_COLUMNS = ("observed_at", "temperature_2m", "_source_month")
# A few missing temperatures are tolerated; more than 1% missing is a broken response.
MAX_MISSING_TEMPERATURE = 0.01


class QualityError(RuntimeError):
    pass


def hours_in_month(month: str) -> int:
    year, mon = (int(x) for x in month.split("-"))
    return 24 * calendar.monthrange(year, mon)[1]


def check_weather(weather, months: list[str]) -> None:
    """One weather row per hour of every month loaded, and temperatures present.

    ``weather`` is a pyarrow table of WEATHER_COLUMNS for those months."""
    counts: dict[str, int] = {}
    for m in weather.column("_source_month").to_pylist():
        counts[m] = counts.get(m, 0) + 1
    for month in months:
        expected = hours_in_month(month)
        if counts.get(month, 0) != expected:
            raise QualityError(
                f"weather_hourly: {counts.get(month, 0)} rows for {month}, expected {expected} (one per hour)")
    if weather.num_rows:
        missing = weather.column("temperature_2m").null_count / weather.num_rows
        if missing > MAX_MISSING_TEMPERATURE:
            raise QualityError(f"weather_hourly: {missing:.1%} of temperatures missing")


def run_all(months: list[str] | None = None) -> None:
    catalog = load_catalog()

    trips_id = f"{BRONZE_NAMESPACE}.yellow_trips"
    if not catalog.table_exists(trips_id):
        raise QualityError(f"missing bronze table {trips_id}")

    table = catalog.load_table(trips_id)
    # case_sensitive=False: TLC files spell it "PULocationID"; the suite and the
    # SQL layer use lowercase names.
    scan_kwargs: dict = {
        "selected_fields": (*CHECKED_COLUMNS, "_source_month"),
        "case_sensitive": False,
    }
    if months:
        scan_kwargs["row_filter"] = In("_source_month", months)
    trips = table.scan(**scan_kwargs).to_arrow()

    if trips.num_rows == 0:
        raise QualityError("yellow_trips: zero rows (volume anomaly)")
    if months:
        loaded = set(trips.column("_source_month").unique().to_pylist())
        missing = sorted(set(months) - loaded)
        if missing:
            raise QualityError(f"yellow_trips: no rows for {missing} (volume anomaly)")

    df = trips.to_pandas()
    df.columns = [c.lower() for c in df.columns]
    try:
        assert_valid(df)
    except ValueError as exc:
        raise QualityError(str(exc)) from exc

    weather_id = f"{BRONZE_NAMESPACE}.weather_hourly"
    if not catalog.table_exists(weather_id):
        raise QualityError(f"missing bronze table {weather_id}")
    weather_kwargs: dict = {"selected_fields": WEATHER_COLUMNS}
    if months:
        weather_kwargs["row_filter"] = In("_source_month", months)
    weather = catalog.load_table(weather_id).scan(**weather_kwargs).to_arrow()
    check_weather(weather, months or sorted(set(weather.column("_source_month").to_pylist())))

    scope = ", ".join(months) if months else "all months"
    print(f"quality gate passed: {trips.num_rows:,} bronze trip rows, "
          f"{weather.num_rows:,} weather hours ({scope})", flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the bronze quality gate")
    from ingestion.http_utils import month

    parser.add_argument("--months", nargs="*", type=month, help="YYYY-MM months to check (default: all)")
    args = parser.parse_args(argv)
    try:
        run_all(args.months or None)
    except QualityError as exc:
        print(f"QUALITY GATE FAILED: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
