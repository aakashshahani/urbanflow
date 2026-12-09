"""Public docs describe the project, not a job search."""
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
PUBLIC_DOCS = ["README.md", "docs/architecture.md"]


@pytest.mark.parametrize("doc", PUBLIC_DOCS)
def test_public_docs_have_no_job_hunt_language(doc):
    text = (ROOT / doc).read_text(encoding="utf-8").lower()
    for phrase in ("resume", "interview", "target companies", "higher-signal"):
        assert phrase not in text, f"{doc} mentions {phrase!r}"


@pytest.mark.parametrize("doc", PUBLIC_DOCS)
def test_docs_do_not_describe_aws_as_live(doc):
    text = (ROOT / doc).read_text(encoding="utf-8").lower()
    assert "97.4% fewer" not in text          # that is the row ratio, not bytes
    assert "final deploy" not in text
