import time
from uuid import uuid4

import httpx
import pytest

BASE = "http://localhost:8000"


@pytest.mark.integration
def test_async_pipeline_matches_monolith():
    body = {
        "incident_id": uuid4().hex,
        "namespace": "payments",
        "pod": "checkout-7d9f",
        "events": "Last State: Terminated Reason: OOMKilled Exit Code: 137",
        "logs": "java.lang.OutOfMemoryError: Java heap space",
    }
    assert httpx.post(f"{BASE}/incidents", json=body).status_code == 202

    doc = {}
    for _ in range(150):
        response = httpx.get(f"{BASE}/incidents/{body['incident_id']}")
        doc = response.json()
        if doc["status"] in ("done", "failed"):
            break
        time.sleep(2)

    assert doc["status"] == "done"
    mono = httpx.post(f"{BASE}/diagnose", json=body, timeout=300).json()
    assert doc["incident_type"] == mono["incident_type"]
    assert [hit["source"] for hit in doc["hits"]] == [hit["source"] for hit in mono["hits"]]
