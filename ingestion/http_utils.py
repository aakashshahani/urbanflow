"""HTTP and argument helpers shared by the ingestion sources.

Downloads retry with exponential backoff on rate limits, server errors and dropped
connections, and a body shorter than its Content-Length is an error rather than a
silently truncated month.
"""
from __future__ import annotations

import argparse
import re

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

RETRY = Retry(
    total=5,
    backoff_factor=2,  # 0s, 4s, 8s, 16s, 32s between attempts
    status_forcelist=(429, 500, 502, 503, 504),
    allowed_methods=("GET", "HEAD"),
    respect_retry_after_header=True,
)

_MONTH = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def session() -> requests.Session:
    s = requests.Session()
    adapter = HTTPAdapter(max_retries=RETRY)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    return s


def check_complete(resp: requests.Response) -> None:
    """Raise if an uncompressed body is shorter than the server said it would be."""
    expected = resp.headers.get("Content-Length")
    encoding = resp.headers.get("Content-Encoding", "identity")
    if expected is not None and encoding == "identity" and int(expected) != len(resp.content):
        raise OSError(f"truncated download from {resp.url}: {len(resp.content):,} of {int(expected):,} bytes")


def get(url: str, **kwargs) -> requests.Response:
    with session() as s:
        resp = s.get(url, **kwargs)
    resp.raise_for_status()
    check_complete(resp)
    return resp


def exists(url: str) -> bool:
    """Is there a file at this address? TLC's host answers 403 for one it doesn't have.
    Any other failure raises: an outage must not look like an unpublished month."""
    with session() as s:
        resp = s.head(url, timeout=30, allow_redirects=True)
    if resp.status_code in (403, 404):
        return False
    resp.raise_for_status()
    return True


def month(value: str) -> str:
    """argparse type for a YYYY-MM month."""
    if not _MONTH.match(value):
        raise argparse.ArgumentTypeError(f"{value!r} is not a YYYY-MM month")
    return value
