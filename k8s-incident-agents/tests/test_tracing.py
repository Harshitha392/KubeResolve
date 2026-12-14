from shared import tracing


def test_tracing_is_disabled_without_configuration(monkeypatch):
    from shared.config import settings

    monkeypatch.setattr(settings, "langfuse_enabled", False)
    monkeypatch.setattr(tracing, "_client", None)
    assert tracing.get_tracing_client() is None


def test_trace_helpers_are_noops_without_a_trace():
    tracing.end_generation(None, "ignored")
    tracing.end_trace(None, {"status": "ignored"})
    tracing.flush_tracing()


def test_trace_id_is_deterministic_for_non_hex_ids():
    first = tracing.trace_id_from_incident_id("inc-001")
    second = tracing.trace_id_from_incident_id("inc-001")
    assert first == second
    assert len(first) == 32
    assert all(character in "0123456789abcdef" for character in first)


def test_start_trace_never_changes_result_when_tracer_fails(monkeypatch):
    from shared.config import settings

    monkeypatch.setattr(settings, "langfuse_enabled", True)
    monkeypatch.setattr(settings, "langfuse_public_key", "pk")
    monkeypatch.setattr(settings, "langfuse_secret_key", "sk")

    class FailingTraceClient:
        def trace(self, **kwargs):
            raise RuntimeError("tracing unavailable")

    monkeypatch.setattr(tracing, "_client", FailingTraceClient())
    assert tracing.start_trace("inc-001", "test") is None


def test_disabled_tracing_does_not_import_langfuse(monkeypatch):
    import sys
    from shared.config import settings

    monkeypatch.setattr(settings, "langfuse_enabled", False)
    monkeypatch.setattr(tracing, "_client", None)
    sys.modules.pop("langfuse", None)
    assert tracing.get_tracing_client() is None
    assert "langfuse" not in sys.modules


def test_sync_and_async_paths_have_distinct_trace_ids():
    sync_id = tracing.sync_trace_id_from_incident_id("inc-001")
    async_id = tracing.trace_id_from_incident_id("inc-001")
    assert sync_id != async_id
    assert len(sync_id) == len(async_id) == 32
