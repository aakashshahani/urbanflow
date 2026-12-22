"""Great Expectations suite for bronze yellow trips.

Runs against an in-memory dataframe through an ephemeral GX context, so it needs no
persisted GX project on disk and can gate the pipeline from inside the Airflow task.
`validate_df` returns the raw result; `assert_valid` raises so the DAG fails on a bad load.
"""
from __future__ import annotations

import os

import great_expectations as gx
from great_expectations import expectations as gxe

SUITE_NAME = "bronze_yellow_trips"
# Columns the suite reads; the gate scans only these from bronze.
CHECKED_COLUMNS = ("tpep_pickup_datetime", "pulocationid", "total_amount", "trip_distance", "passenger_count")


# A month of yellow trips is about 3M rows; a load far below that is a broken
# download or a partial month, not a quiet month. Override with GATE_MIN_ROWS.
DEFAULT_MIN_ROWS = 1_000_000
# TLC zone ids run 1-265 (264 and 265 are "unknown" and "outside NYC").
MAX_ZONE_ID = 265


def min_rows_from_env() -> int:
    return int(os.getenv("GATE_MIN_ROWS", str(DEFAULT_MIN_ROWS)))


def build_suite(min_rows: int | None = None) -> gx.ExpectationSuite:
    # Bronze is raw. This gate checks that a full load arrived, keys are present and
    # in range, and values are not corrupt. Business rules (positive fare, non-zero
    # distance) are enforced downstream by the silver filter and dbt tests, so a real
    # load with the usual refunds and zero-distance trips is not wrongly rejected here.
    # Tolerances: `mostly` lets the rare outlier through (1% for fares and distances,
    # 5% for passenger counts, 10% nulls in the value columns) while still catching a
    # broken load. Passenger counts may be half empty: TLC left 5% blank in January 2024
    # but 15 to 31% in every 2025 and 2026 month checked.
    suite = gx.ExpectationSuite(name=SUITE_NAME)
    floor = min_rows_from_env() if min_rows is None else min_rows
    suite.add_expectation(gxe.ExpectTableRowCountToBeBetween(min_value=floor))
    suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column="tpep_pickup_datetime"))
    suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column="pulocationid"))
    suite.add_expectation(
        gxe.ExpectColumnValuesToBeBetween(column="pulocationid", min_value=1, max_value=MAX_ZONE_ID)
    )
    for column, mostly in (("total_amount", 0.9), ("trip_distance", 0.9), ("passenger_count", 0.5)):
        suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column=column, mostly=mostly))
    suite.add_expectation(
        gxe.ExpectColumnValuesToBeBetween(
            column="total_amount", min_value=-1000, max_value=100000, mostly=0.99
        )
    )
    suite.add_expectation(
        gxe.ExpectColumnValuesToBeBetween(
            column="trip_distance", min_value=0, max_value=1000, mostly=0.99
        )
    )
    suite.add_expectation(
        gxe.ExpectColumnValuesToBeBetween(
            column="passenger_count", min_value=0, max_value=9, mostly=0.95
        )
    )
    return suite


def validate_df(df, min_rows: int | None = None):
    """Validate a pandas dataframe against the suite and return the result object."""
    context = gx.get_context(mode="ephemeral")
    suite = context.suites.add(build_suite(min_rows))
    source = context.data_sources.add_pandas("bronze")
    asset = source.add_dataframe_asset(name="yellow_trips")
    batch_def = asset.add_batch_definition_whole_dataframe("whole")
    validation = context.validation_definitions.add(
        gx.ValidationDefinition(data=batch_def, suite=suite, name="bronze_yellow_trips_vd")
    )
    return validation.run(batch_parameters={"dataframe": df})


def failed_expectations(result) -> list[tuple[str, str | None]]:
    """(expectation type, column) for every expectation that failed."""
    return [
        (r["expectation_config"]["type"], r["expectation_config"]["kwargs"].get("column"))
        for r in result["results"]
        if not r["success"]
    ]


def assert_valid(df, min_rows: int | None = None) -> None:
    """Raise ValueError if any expectation fails."""
    result = validate_df(df, min_rows)
    if not result.success:
        raise ValueError(f"trip quality suite failed: {failed_expectations(result)}")
