"""The bronze trip suite must pass clean data and fail dirty data."""
from __future__ import annotations

import pandas as pd
import pytest

from quality.expectations.trip_suite import assert_valid, validate_df

CLEAN = pd.DataFrame(
    {
        "tpep_pickup_datetime": ["2024-01-01 00:00:00", "2024-01-01 01:00:00"],
        "pulocationid": [100, 132],
        "total_amount": [18.5, 42.0],
        "trip_distance": [3.1, 9.4],
        "passenger_count": [1, 2],
    }
)

DIRTY = pd.DataFrame(
    {
        "tpep_pickup_datetime": ["2024-01-01 00:00:00", None],   # missing key
        "pulocationid": [100, 132],
        "total_amount": [18.5, 42.0],
        "trip_distance": [3.1, 5000.0],   # corrupt distance, past sanity bound
        "passenger_count": [1, 99],       # corrupt count, past sanity bound
    }
)


def test_clean_data_passes():
    assert validate_df(CLEAN, min_rows=1).success is True


def test_dirty_data_fails():
    assert validate_df(DIRTY, min_rows=1).success is False


def test_assert_valid_raises_on_dirty():
    with pytest.raises(ValueError):
        assert_valid(DIRTY, min_rows=1)


def _clean(n=20):
    return pd.DataFrame({
        "tpep_pickup_datetime": ["2024-01-01 00:00:00"] * n,
        "pulocationid": [132] * n,
        "total_amount": [18.5] * n,
        "trip_distance": [3.1] * n,
        "passenger_count": [1.0] * n,
    })


def _with(column, values):
    df = _clean()
    df[column] = df[column].astype(object)
    for i, v in enumerate(values):
        df.at[i, column] = v
    return df


# One fault per frame; each must trip exactly the expectation written for it.
FAULTS = [
    ("pulocationid", [0], "expect_column_values_to_be_between"),
    ("pulocationid", [266], "expect_column_values_to_be_between"),
    ("total_amount", [None] * 3, "expect_column_values_to_not_be_null"),        # 15% null
    ("trip_distance", [None] * 3, "expect_column_values_to_not_be_null"),
    ("passenger_count", [None] * 11, "expect_column_values_to_not_be_null"),      # 55% null
    ("total_amount", [200000.0], "expect_column_values_to_be_between"),          # 5% > 1%
    ("trip_distance", [-1.0], "expect_column_values_to_be_between"),
    ("passenger_count", [12.0, 12.0], "expect_column_values_to_be_between"),     # 10% > 5%
]


@pytest.mark.parametrize("column,values,expectation", FAULTS)
def test_each_fault_trips_only_its_own_expectation(column, values, expectation):
    from quality.expectations.trip_suite import failed_expectations

    assert validate_df(_clean(), min_rows=1).success is True
    result = validate_df(_with(column, values), min_rows=1)
    assert failed_expectations(result) == [(expectation, column)]


def test_null_pickup_key_fails_even_once():
    from quality.expectations.trip_suite import failed_expectations

    result = validate_df(_with("tpep_pickup_datetime", [None]), min_rows=1)
    assert failed_expectations(result) == [("expect_column_values_to_not_be_null", "tpep_pickup_datetime")]


def test_rows_floor_and_its_env_override(monkeypatch):
    from quality.expectations.trip_suite import DEFAULT_MIN_ROWS, failed_expectations

    assert DEFAULT_MIN_ROWS >= 1_000_000
    result = validate_df(_clean(20), min_rows=21)
    assert failed_expectations(result) == [("expect_table_row_count_to_be_between", None)]
    monkeypatch.setenv("GATE_MIN_ROWS", "20")
    assert validate_df(_clean(20)).success is True
    monkeypatch.delenv("GATE_MIN_ROWS")
    assert validate_df(_clean(20)).success is False   # the default floor rejects a tiny load


class _Scan:
    def __init__(self, table):
        self._table = table

    def to_arrow(self):
        return self._table


class _Table:
    def __init__(self, arrow):
        self.arrow = arrow
        self.scan_kwargs = None

    def scan(self, **kwargs):
        self.scan_kwargs = kwargs
        return _Scan(self.arrow)


def _weather(months, hours=None, temperature=5.0):
    import pyarrow as pa

    from quality.run_checks import hours_in_month

    rows = [m for m in months for _ in range(hours or hours_in_month(m))]
    return pa.table({
        "observed_at": ["2024-01-01T00:00"] * len(rows),
        "temperature_2m": pa.array([temperature] * len(rows), pa.float64()),
        "_source_month": rows,
    })


class _Catalog:
    def __init__(self, table, weather=None):
        self.tables = {
            "bronze.yellow_trips": table,
            "bronze.weather_hourly": weather or _Table(_weather(["2024-01"])),
        }

    def table_exists(self, ident):
        return ident in self.tables

    def load_table(self, ident):
        return self.tables[ident]


@pytest.fixture(autouse=True)
def _tiny_floor(monkeypatch):
    # the fake bronze tables hold a few rows, not a month
    monkeypatch.setenv("GATE_MIN_ROWS", "1")


def _bronze(months):
    import pyarrow as pa

    n = len(months)
    return pa.table({
        "tpep_pickup_datetime": ["2024-01-01 00:00:00"] * n,
        "PULocationID": [100] * n,   # TLC's own casing
        "total_amount": [18.5] * n,
        "trip_distance": [3.1] * n,
        "passenger_count": [1] * n,
        "_source_month": months,
    })


def test_gate_scans_only_requested_months_case_insensitively(monkeypatch):
    from quality import run_checks

    table = _Table(_bronze(["2024-01", "2024-01"]))
    monkeypatch.setattr(run_checks, "load_catalog", lambda: _Catalog(table))
    run_checks.run_all(["2024-01"])
    assert table.scan_kwargs["case_sensitive"] is False
    assert "row_filter" in table.scan_kwargs


def test_gate_fails_when_a_requested_month_is_missing(monkeypatch):
    from quality import run_checks

    table = _Table(_bronze(["2024-01"]))
    monkeypatch.setattr(run_checks, "load_catalog", lambda: _Catalog(table))
    with pytest.raises(run_checks.QualityError, match="2024-02"):
        run_checks.run_all(["2024-01", "2024-02"])


@pytest.mark.parametrize("months", [None, ["2024-01"]], ids=["all months", "one month"])
def test_gate_fails_on_an_empty_table(monkeypatch, months):
    from quality import run_checks

    monkeypatch.setattr(run_checks, "load_catalog", lambda: _Catalog(_Table(_bronze([]))))
    with pytest.raises(run_checks.QualityError, match="zero rows"):
        run_checks.run_all(months)


def test_weather_gate_wants_every_hour_of_the_month():
    from quality.run_checks import QualityError, check_weather, hours_in_month

    assert hours_in_month("2024-01") == 744 and hours_in_month("2024-02") == 696
    check_weather(_weather(["2024-01"]), ["2024-01"])
    with pytest.raises(QualityError, match="743 rows"):
        check_weather(_weather(["2024-01"], hours=743), ["2024-01"])
    with pytest.raises(QualityError, match="2024-02"):
        check_weather(_weather(["2024-01"]), ["2024-01", "2024-02"])


def test_weather_gate_rejects_missing_temperatures():
    import pyarrow as pa

    from quality.run_checks import QualityError, check_weather

    table = _weather(["2024-01"])
    temps = [None] * 10 + [5.0] * (table.num_rows - 10)   # 1.3% missing
    table = table.set_column(1, "temperature_2m", pa.array(temps, pa.float64()))
    with pytest.raises(QualityError, match="temperatures missing"):
        check_weather(table, ["2024-01"])


def test_gate_fails_without_the_weather_for_the_month(monkeypatch):
    from quality import run_checks

    trips = _Table(_bronze(["2024-01"]))
    weather = _Table(_weather(["2024-01"], hours=700))
    monkeypatch.setattr(run_checks, "load_catalog", lambda: _Catalog(trips, weather))
    with pytest.raises(run_checks.QualityError, match="weather_hourly"):
        run_checks.run_all(["2024-01"])
    assert weather.scan_kwargs["row_filter"] is not None
