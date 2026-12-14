import fakeredis

from shared import results


def test_status_never_regresses(monkeypatch):
    monkeypatch.setattr(results, "_r", fakeredis.FakeRedis(decode_responses=True))
    assert results.put_queued("a") is True
    assert results.put_queued("a") is False
    results.advance("a", "done", {"plan": {}})
    results.advance("a", "classified", {"incident_type": "OOMKilled"})
    assert results.get("a")["status"] == "done"


def test_failed_status_is_terminal(monkeypatch):
    monkeypatch.setattr(results, "_r", fakeredis.FakeRedis(decode_responses=True))
    assert results.put_queued("b") is True
    results.advance("b", "failed", {"error": "planner: Ollama down"})
    results.advance("b", "done", {"plan": {}})
    assert results.get("b")["status"] == "failed"


def test_done_overwrites_failed_but_failed_never_overwrites_done(monkeypatch):
    monkeypatch.setattr(results, "_r", fakeredis.FakeRedis(decode_responses=True))
    assert results.put_queued("b") is True
    results.advance("b", "failed", {"error": "planner: Ollama down"})
    results.advance("b", "done", {"plan": {}})
    assert results.get("b")["status"] == "done"
    results.advance("b", "failed", {"error": "stale replay failure"})
    assert results.get("b")["status"] == "done"
