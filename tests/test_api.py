"""The metrics API binds parameters correctly for both backends (no database)."""
from __future__ import annotations

import pytest

from api import main


class _Cursor:
    description = (("pickup_hour",), ("trip_count",))

    def __init__(self, log):
        self.log = log

    def execute(self, sql, params):
        self.log.append((sql, params))

    def fetchall(self):
        return [("2024-01-01 08:00", 12)]


class _Conn:
    def __init__(self, log):
        self.log = log
        self.closed = False

    def cursor(self):
        return _Cursor(self.log)

    def close(self):
        self.closed = True


@pytest.mark.parametrize("style", ["qmark", "pyformat"])
def test_zone_demand_binds_params_per_driver(monkeypatch, style):
    log: list = []
    conn = _Conn(log)
    monkeypatch.setattr(main, "_connect", lambda: (conn, style))

    out = main.zone_demand(zone_id=132, limit=5)

    assert out == {"zone_id": 132, "rows": [{"pickup_hour": "2024-01-01 08:00", "trip_count": 12}]}
    sql, params = log[0]
    if style == "qmark":
        assert "pickup_zone_id = ?" in sql and "limit ?" in sql and params == [132, 5]
    else:
        assert "%(zone_id)s" in sql and "%(limit)s" in sql and params == {"zone_id": 132, "limit": 5}
    assert conn.closed


@pytest.fixture
def client(monkeypatch):
    from fastapi.testclient import TestClient

    calls: list = []

    def fake_query(sql, params=None):
        calls.append(params)
        return []

    monkeypatch.setattr(main, "_query", fake_query)
    c = TestClient(main.app)
    c.calls = calls
    return c


@pytest.mark.parametrize(
    "params",
    [{"zone_id": 0}, {"zone_id": 266}, {"zone_id": 132, "limit": 169},
     {"zone_id": 132, "limit": 0}, {}],
)
def test_out_of_range_params_are_rejected_before_any_query(client, params):
    r = client.get("/metrics/zone-demand", params=params)
    assert r.status_code == 422
    assert client.calls == []


def test_valid_zone_without_trips_is_an_empty_200(client):
    r = client.get("/metrics/zone-demand", params={"zone_id": 265, "limit": 168})
    assert r.status_code == 200
    assert r.json() == {"zone_id": 265, "rows": []}
    assert client.calls == [{"zone_id": 265, "limit": 168}]


def test_warehouse_errors_become_503(monkeypatch):
    from fastapi.testclient import TestClient

    def broken(sql, params=None):
        raise ConnectionError("trino is down")

    monkeypatch.setattr(main, "_query", broken)
    r = TestClient(main.app).get("/metrics/zone-demand", params={"zone_id": 132})
    assert r.status_code == 503
    assert "trino" not in r.text


def test_a_warehouse_that_stops_answering_is_a_quick_503(monkeypatch):
    import socket
    import time

    from fastapi.testclient import TestClient

    with socket.socket() as silent:  # accepts connections, never answers
        silent.bind(("127.0.0.1", 0))
        silent.listen()
        monkeypatch.setenv("URBANFLOW_TARGET", "local")
        monkeypatch.setenv("TRINO_HOST", "127.0.0.1")
        monkeypatch.setenv("TRINO_PORT", str(silent.getsockname()[1]))
        started = time.perf_counter()
        r = TestClient(main.app).get("/metrics/zone-demand", params={"zone_id": 5})
        assert r.status_code == 503
        assert time.perf_counter() - started < 30  # two tries; it was minutes
