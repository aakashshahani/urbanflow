"""The site's exported JSON agrees with itself and with the fact table the CI run checks."""
import json
from pathlib import Path

import pytest

DATA = Path(__file__).resolve().parents[1] / "site" / "data"
FACT_TRIPS = 2_871_948          # gold.fact_trips for January 2024, asserted by CI
HOURS_IN_JANUARY = 31 * 24
WEEKDAYS, WEEKEND_DAYS = 23, 8  # January 2024


def _load(name):
    return json.loads((DATA / name).read_text(encoding="utf-8"))


def test_every_file_the_page_fetches_is_committed():
    for name in ("zones.topo.json", "zone_hours.json", "zones.json", "city_hours.json", "totals.json"):
        assert (DATA / name).is_file(), name


def test_trip_totals_agree_everywhere():
    totals = _load("totals.json")[0]
    assert totals["trips"] == FACT_TRIPS
    assert sum(z["trips"] for z in _load("zones.json")) == FACT_TRIPS
    assert sum(h["trips"] for h in _load("city_hours.json")) == FACT_TRIPS
    assert (totals["first_day"], totals["last_day"]) == ("2024-01-01", "2024-01-31")


def test_one_city_row_per_hour_of_the_month():
    hours = [h["hour"] for h in _load("city_hours.json")]
    assert len(hours) == len(set(hours)) == HOURS_IN_JANUARY


def test_zone_hour_averages_add_back_up_to_the_month():
    zone_hours = _load("zone_hours.json")
    assert all(len(z["wd"]) == 24 and len(z["we"]) == 24 for z in zone_hours.values())
    rebuilt = sum(sum(z["wd"]) * WEEKDAYS + sum(z["we"]) * WEEKEND_DAYS for z in zone_hours.values())
    # averages are rounded to two decimals, so allow a hair of drift
    assert rebuilt == pytest.approx(FACT_TRIPS, rel=0.001)
    known = {str(z["zone_id"]) for z in _load("zones.json")}
    assert set(zone_hours) <= known


def test_map_has_all_263_zone_shapes():
    topo = _load("zones.topo.json")
    geometries = topo["objects"]["taxi_zones"]["geometries"]
    assert len(geometries) == 263
    assert len({g["properties"]["id"] for g in geometries}) == 263
