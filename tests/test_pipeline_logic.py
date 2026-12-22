"""Unit tests for the small pieces of logic the end-to-end run depends on: lineage
columns, the weather request, the gate's month filter, the pruning gate in
check_pipeline, the EXPLAIN parser and the site's zone-hour packing. No network, no stack."""
from __future__ import annotations

import io
import re
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion import tlc, weather
from scripts import check_pipeline, export_site_data, measure_scan


class _Resp:
    def __init__(self, content: bytes = b"", payload: dict | None = None):
        self.content = content
        self._payload = payload
        self.headers = {"Content-Length": str(len(content))}

    def raise_for_status(self):
        pass

    def json(self):
        return self._payload


def _parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def test_tlc_fetch_month_stamps_lineage_on_every_row(monkeypatch):
    raw = pa.table({f.name: pa.nulls(3, f.type) for f in tlc.BRONZE_SCHEMA}
                   | {"PULocationID": pa.array([1, 2, 3], pa.int32())})
    seen = {}

    def fake_get(url, **kwargs):
        seen["url"] = url
        return _Resp(content=_parquet_bytes(raw))

    monkeypatch.setattr(tlc.http_utils, "get", fake_get)
    out = tlc.fetch_month("yellow", "2024-01")

    assert seen["url"].endswith("/yellow_tripdata_2024-01.parquet")
    assert out.num_rows == 3
    assert out.column("_source_dataset").to_pylist() == ["yellow"] * 3
    assert out.column("_source_month").to_pylist() == ["2024-01"] * 3
    assert out.column("PULocationID").to_pylist() == [1, 2, 3]


def test_weather_fetch_month_asks_for_new_york_local_hours(monkeypatch):
    seen = {}
    hourly = {
        "time": ["2024-01-01T00:00", "2024-01-01T01:00"],
        "temperature_2m": [3.5, 3.1],
        "precipitation": [0.0, 0.4],
        "wind_speed_10m": [10.0, 12.5],
        "weather_code": [3, 61],
    }

    def fake_get(url, params=None, **kwargs):
        seen["params"] = params
        return _Resp(payload={"hourly": hourly})

    monkeypatch.setattr(weather.http_utils, "get", fake_get)
    out = weather.fetch_month(40.7, -74.0, "2024-01")

    params = seen["params"]
    assert params["timezone"] == "America/New_York"
    assert (params["start_date"], params["end_date"]) == ("2024-01-01", "2024-01-31")
    assert set(params["hourly"].split(",")) == {
        "temperature_2m", "precipitation", "wind_speed_10m", "weather_code"}
    assert out.column("_source_month").to_pylist() == ["2024-01", "2024-01"]
    assert out.column("precipitation").to_pylist() == [0.0, 0.4]


def test_gate_filters_the_scan_to_exactly_the_requested_months(monkeypatch):
    from pyiceberg.expressions import In

    from quality import run_checks
    from tests.test_quality import _bronze, _Catalog, _Table

    table = _Table(_bronze(["2024-01", "2024-01"]))
    monkeypatch.setattr(run_checks, "load_catalog", lambda: _Catalog(table))
    monkeypatch.setattr(run_checks, "assert_valid", lambda df: None)
    run_checks.run_all(["2024-01"])
    assert table.scan_kwargs["row_filter"] == In("_source_month", ["2024-01"])

    run_checks.run_all(None)
    assert "row_filter" not in table.scan_kwargs


PLAN = """\
Fragment 0 [SINGLE]
    Output[columnNames = [c, rev]]
        Input: 1 row (18B), Filtered: 0.00%, Physical input: 0B
Fragment 1 [SOURCE]
    ScanFilterProject[table = iceberg:gold.fact_trips$data@123, filterPredicate = true]
        Layout: [total_amount:decimal(10,2)]
        Input: 74,842 rows (1.31MB), Filtered: 0.00%, Physical input: 2.23MB
"""


def test_scan_stats_reads_the_fact_scan_not_the_first_input_line():
    assert measure_scan.scan_stats(PLAN) == {
        "rows": 74842, "filtered_pct": 0.0, "physical": "2.23MB"}
    assert measure_scan.scan_stats("Fragment 0 [SINGLE]\n  Input: 5 rows") is None


def _fake_warehouse(monkeypatch, rows: int, keys: int, scanned: int, mart: int = 10,
                    silver: int | None = None, backwards: int = 3, duplicates: int = 0):
    answers = {
        "select count(*) from gold.fact_trips": rows,
        "select count(distinct trip_key) from gold.fact_trips": keys,
        "select count(*) from gold.mart_zone_hourly_demand": mart,
        check_pipeline.SILVER_ROWS: rows + backwards + duplicates if silver is None else silver,
        check_pipeline.ENDS_BEFORE_START: backwards,
        check_pipeline.EXACT_DUPLICATES: duplicates,
    }
    monkeypatch.setattr(check_pipeline, "_scalar", lambda sql: answers[sql])
    monkeypatch.setattr(check_pipeline, "run_explain", lambda sql: "plan")
    monkeypatch.setattr(check_pipeline, "scan_stats",
                        lambda plan: {"rows": scanned, "filtered_pct": 0.0, "physical": "1MB"})


@pytest.mark.parametrize(
    "rows,keys,scanned,expect,code",
    [
        (1000, 1000, 40, 1000, 0),    # 4% of the fact read: pruning works
        (1000, 1000, 60, 1000, 1),    # 6%: over the 5% gate
        (1000, 999, 40, None, 1),     # a duplicated trip_key
        (1000, 1000, 40, 1001, 1),    # a re-run changed the row count
        (0, 0, 0, None, 1),           # empty fact
    ],
)
def test_check_pipeline_gates(monkeypatch, rows, keys, scanned, expect, code):
    _fake_warehouse(monkeypatch, rows, keys, scanned)
    argv = [] if expect is None else ["--expect-rows", str(expect)]
    assert check_pipeline.main(argv) == code


def test_check_pipeline_fails_on_an_empty_mart(monkeypatch):
    _fake_warehouse(monkeypatch, 1000, 1000, 40, mart=0)
    assert check_pipeline.main([]) == 1


def test_compact_zone_hours_packs_weekday_and_weekend_by_hour():
    rows = [
        {"zone_id": 132, "is_weekend": False, "hour": 7, "trips_per_day": 120.5},
        {"zone_id": 132, "is_weekend": True, "hour": 23, "trips_per_day": 80.0},
        {"zone_id": 1, "is_weekend": False, "hour": 0, "trips_per_day": 2.0},
    ]
    out = export_site_data._compact_zone_hours(rows)
    assert set(out) == {"132", "1"}
    assert out["132"]["wd"][7] == 120.5 and out["132"]["we"][23] == 80.0
    assert sum(out["132"]["wd"]) == 120.5 and sum(out["132"]["we"]) == 80.0
    assert len(out["1"]["wd"]) == 24 and len(out["1"]["we"]) == 24


@pytest.mark.parametrize("silver", [1002, 1004])   # the fact holds a trip silver lacks, or lost one
def test_check_pipeline_fails_when_fact_and_silver_disagree(monkeypatch, silver):
    _fake_warehouse(monkeypatch, 1000, 1000, 40, silver=silver, backwards=3)
    assert check_pipeline.main([]) == 1


@pytest.mark.parametrize("duplicates,code", [(1, 0), (500, 1)])   # one repeated trip, or a double load
def test_check_pipeline_allows_a_stray_duplicate_but_not_a_double_load(monkeypatch, duplicates, code):
    _fake_warehouse(monkeypatch, 1_000_000, 1_000_000, 40, duplicates=duplicates)
    assert check_pipeline.main([]) == code


def test_fingerprint_line_is_stable_and_readable():
    parts = {
        "silver_trips": (2872004,),
        "fact": (2871948, "78486550.00", "10712345.67", bytes([0x01, 0xAB])),
        "bronze_trips": (2964624,),
    }
    line = check_pipeline.format_fingerprint(parts)
    assert line == ("bronze_trips=2964624 fact=2871948,78486550.00,10712345.67,01ab "
                    "silver_trips=2872004")
    assert line == check_pipeline.format_fingerprint(dict(reversed(parts.items())))
    assert set(check_pipeline.FINGERPRINT_SQL) == {
        "bronze_trips", "bronze_weather", "silver_trips", "fact", "dim_weather"}


def test_fingerprint_mode_prints_one_line_and_skips_the_checks(monkeypatch, capsys):
    monkeypatch.setattr(check_pipeline, "_row", lambda sql: (7,))
    monkeypatch.setattr(check_pipeline, "_scalar", lambda sql: pytest.fail("ran the checks"))
    assert check_pipeline.main(["--fingerprint"]) == 0
    out = capsys.readouterr().out.strip().splitlines()
    assert len(out) == 1 and out[0].startswith("bronze_trips=7 ")


def test_airflow_installs_the_versions_ci_tests_with():
    """Unpinned, the Airflow image picked up a pyiceberg that cannot write with its pyarrow."""
    root = Path(__file__).resolve().parents[1]
    pin = re.compile(r"([\w.\[\]-]+)==([\w.]+)")
    tested = dict(pin.findall((root / "requirements-e2e.txt").read_text(encoding="utf-8")))
    block = re.search(r"_PIP_ADDITIONAL_REQUIREMENTS: >-\n((?: {6}.*\n)+)",
                      (root / "docker-compose.yml").read_text(encoding="utf-8")).group(1)
    installed = dict(pin.findall(block))
    assert len(installed) == len(block.split())     # every one is pinned
    assert installed == {name: tested[name] for name in installed}
