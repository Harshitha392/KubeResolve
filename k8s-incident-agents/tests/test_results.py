import fakeredis

from shared import results


def test_status_never_regresses(monkeypatch):
    monkeypatch.setattr(results, "_r", fakeredis.FakeRedis(decode_responses=True))
    assert results.put_queued("a") is True
    assert results.put_queued("a") is False
    results.advance("a", "done", {"plan": {}})
    results.advance("a", "classified", {"incident_type": "OOMKilled"})
    assert results.get("a")["status"] == "done"
