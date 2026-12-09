"""Unit tests for the pure ingestion logic (no network, no stack)."""
from __future__ import annotations

import pytest

from ingestion import tlc, weather


def test_tlc_url_shape():
    url = tlc._url("yellow", "2024-01")
    assert url.endswith("/yellow_tripdata_2024-01.parquet")
    assert url.startswith("https://")


def test_unknown_dataset_rejected():
    with pytest.raises(SystemExit):
        tlc.ingest("purple", ["2024-01"])


@pytest.mark.parametrize(
    "month,expected",
    [
        ("2024-01", ("2024-01-01", "2024-01-31")),
        ("2024-02", ("2024-02-01", "2024-02-29")),  # leap year
        ("2023-02", ("2023-02-01", "2023-02-28")),
        ("2024-04", ("2024-04-01", "2024-04-30")),
    ],
)
def test_month_bounds(month, expected):
    assert weather._month_bounds(month) == expected


class _FakeTable:
    def __init__(self):
        self.calls = []

    def append(self, data):
        self.calls.append(("append", data.num_rows, None))

    def overwrite(self, data, overwrite_filter):
        self.calls.append(("overwrite", data.num_rows, overwrite_filter))


class _FakeCatalog:
    def __init__(self):
        self.tables: dict[str, _FakeTable] = {}

    def list_namespaces(self):
        return [("bronze",)]

    def create_namespace(self, ns):
        pass

    def table_exists(self, ident):
        return ident in self.tables

    def create_table(self, ident, schema):
        self.tables[ident] = _FakeTable()
        return self.tables[ident]

    def load_table(self, ident):
        return self.tables[ident]


def test_rerunning_a_month_replaces_instead_of_appending():
    import pyarrow as pa
    from pyiceberg.expressions import EqualTo

    from ingestion.io_utils import write_bronze

    catalog = _FakeCatalog()
    data = pa.table({"x": [1, 2], "_source_month": ["2024-01", "2024-01"]})
    write_bronze("t", data, replace_month="2024-01", catalog=catalog)
    write_bronze("t", data, replace_month="2024-01", catalog=catalog)

    calls = catalog.tables["bronze.t"].calls
    assert calls[0][:2] == ("append", 2)          # first load creates + appends
    assert calls[1][0] == "overwrite"             # re-run replaces that month only
    assert calls[1][2] == EqualTo("_source_month", "2024-01")


@pytest.mark.parametrize("dataset", ["green", "fhvhv"])
def test_only_yellow_trips_are_accepted(dataset):
    # silver, the quality gate and dbt only model yellow cabs
    with pytest.raises(SystemExit):
        tlc.ingest(dataset, ["2024-01"])


@pytest.mark.parametrize("bad", ["2024-13", "2024-1", "24-01", "2024-00", "2024/01", "jan"])
def test_cli_rejects_malformed_months(bad):
    for module in (tlc, weather):
        with pytest.raises(SystemExit):
            module.main(["--months", bad])


def test_month_type_accepts_real_months():
    from ingestion.http_utils import month

    assert month("2024-01") == "2024-01" and month("2023-12") == "2023-12"


class _Body:
    def __init__(self, content, headers):
        self.content = content
        self.headers = headers
        self.url = "https://example.test/f.parquet"


def test_truncated_download_is_an_error():
    from ingestion.http_utils import check_complete

    with pytest.raises(OSError, match="truncated"):
        check_complete(_Body(b"abc", {"Content-Length": "10"}))
    check_complete(_Body(b"abc", {"Content-Length": "3"}))
    check_complete(_Body(b"abc", {}))
    # requests decodes gzip, so the decoded length can't be compared to the header
    check_complete(_Body(b"abcdef", {"Content-Length": "3", "Content-Encoding": "gzip"}))


def test_downloads_retry_rate_limits_and_server_errors():
    from ingestion.http_utils import RETRY, session

    assert {429, 500, 502, 503, 504} <= set(RETRY.status_forcelist)
    assert RETRY.total >= 3 and RETRY.backoff_factor > 0
    assert session().get_adapter("https://d37ci6vzurychx.cloudfront.net").max_retries is RETRY
