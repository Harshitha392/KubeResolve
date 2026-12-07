import pytest

from scripts.ingest_runbooks import ingest


@pytest.mark.integration
def test_runbooks_can_be_ingested():
    count = ingest("runbooks")
    assert count > 0
