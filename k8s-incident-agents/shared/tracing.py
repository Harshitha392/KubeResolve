import hashlib
import logging
import random
import secrets
from contextlib import contextmanager
from threading import Lock
from typing import Iterator, Protocol
from contextvars import ContextVar

from shared.config import settings

log = logging.getLogger(__name__)
_client = None
_tracer_override = None
_client_lock = Lock()

_trace_id_var: ContextVar[str | None] = ContextVar("langfuse_trace_id", default=None)
_trace_path_var: ContextVar[str] = ContextVar("langfuse_trace_path", default="async")

_startup_warning_emitted = False


class Tracer(Protocol):
    def trace(self, **kwargs): ...

    def flush(self, timeout: float | None = None): ...


def set_tracer(tracer: Tracer | None) -> None:
    """Inject a tracer for tests or replace Langfuse with a no-op implementation."""
    global _tracer_override
    _tracer_override = tracer


def trace_id_from_incident_id(incident_id: str) -> str:
    return trace_id_for_path(incident_id, "async")


def sync_trace_id_from_incident_id(incident_id: str) -> str:
    return trace_id_for_path(incident_id, "sync")


def trace_id_for_path(incident_id: str, path: str) -> str:
    seed = f"sync:{incident_id}" if path == "sync" else incident_id
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()[:32]


def _sampled(trace_id: str) -> bool:
    rate = max(0.0, min(1.0, settings.langfuse_sample_rate))
    if rate >= 1.0:
        return True
    if rate <= 0.0:
        return False
    bucket = int(hashlib.sha256(trace_id.encode("utf-8")).hexdigest()[:8], 16)
    return bucket < int(rate * 0xFFFFFFFF)


def parse_traceparent(value: str | bytes | None) -> str | None:
    if isinstance(value, bytes):
        value = value.decode("ascii", errors="ignore")
    if not value:
        return None
    parts = value.strip().split("-")
    if len(parts) != 4:
        return None
    version, trace_id, span_id, flags = parts
    if version != "00" or len(trace_id) != 32 or len(span_id) != 16:
        return None
    if any(c not in "0123456789abcdefABCDEF" for c in trace_id + span_id):
        return None
    return trace_id.lower()


def make_traceparent(incident_id: str | None = None) -> dict[str, str]:
    if not incident_id or not settings.langfuse_enabled:
        return {}
    trace_id = trace_id_from_incident_id(incident_id)
    span_id = secrets.token_hex(8)
    sampled = "01" if _sampled(trace_id) else "00"
    return {"traceparent": f"00-{trace_id}-{span_id}-{sampled}"}


def get_tracing_client():
    global _client, _startup_warning_emitted
    if _tracer_override is not None:
        return _tracer_override
    if not settings.langfuse_enabled:
        return None
    if not settings.langfuse_public_key:
        if not _startup_warning_emitted:
            log.warning("Langfuse tracing disabled at startup: missing LANGFUSE_PUBLIC_KEY")
            _startup_warning_emitted = True
        return None
    if not settings.langfuse_secret_key:
        if not _startup_warning_emitted:
            log.warning("Langfuse tracing disabled at startup: missing LANGFUSE_SECRET_KEY")
            _startup_warning_emitted = True
        return None

    with _client_lock:
        if _client is None:
            try:
                from langfuse import Langfuse

                _client = Langfuse(public_key=settings.langfuse_public_key, secret_key=settings.langfuse_secret_key, host=settings.langfuse_host)
            except Exception as exc:
                if not _startup_warning_emitted:
                    log.warning("Langfuse tracing disabled at startup: Langfuse SDK is unavailable")
                    _startup_warning_emitted = True
                log.debug("Langfuse tracing unavailable: %s", exc)
                return None
    return _client


def captured_text(text: object) -> object:
    if not settings.langfuse_capture_content:
        return {"captured": False}
    value = str(text)
    limit = max(0, settings.langfuse_capture_max_chars)
    return value[:limit]


def start_trace(
    incident_id: str,
    name: str,
    metadata: dict | None = None,
    *,
    trace_id: str | None = None,
    path: str | None = None,
    sampled: bool | None = None,
):
    if path is None:
        path = _trace_path_var.get()
    client = get_tracing_client()
    if client is None:
        return None
    if trace_id is None:
        trace_id = _trace_id_var.get() or trace_id_for_path(incident_id, path)
    else:
        _trace_id_var.set(trace_id)
    _trace_path_var.set(path)
    if sampled is None:
        sampled = _sampled(trace_id)
    if not sampled:
        return None
    try:
        trace_metadata = dict(metadata or {})
        trace_metadata.setdefault("incident_id", incident_id)
        trace_metadata.setdefault("execution_path", path)
        trace_metadata.setdefault("release", settings.app_release if hasattr(settings, "app_release") else __import__("os").getenv("APP_RELEASE", "git"))
        return client.trace(id=trace_id, name=name, metadata=trace_metadata)
    except Exception as exc:
        log.debug("Could not create Langfuse trace %s: %s", incident_id, exc)
        return None


def start_generation(trace, name: str, model: str, input_data: dict | None = None):
    if trace is None:
        return None
    try:
        return trace.generation(name=name, model=model, input=input_data or {})
    except Exception as exc:
        log.warning("Could not create Langfuse generation %s: %s", name, exc)
        return None


@contextmanager
def trace_span(trace, name: str, input_data: dict | None = None) -> Iterator[object | None]:
    span = None
    if trace is not None:
        try:
            span = trace.span(name=name, input=input_data or {})
        except Exception as exc:
            log.warning("Could not create Langfuse span %s: %s", name, exc)

    yield span

    if span is not None:
        try:
            span.end()
        except Exception as exc:
            log.warning("Could not end Langfuse span %s: %s", name, exc)


def end_generation(generation, output: dict | str | None = None, usage: dict | None = None) -> None:
    if generation is None:
        return
    try:
        generation.end(output=captured_text(output), usage=usage)
    except Exception as exc:
        log.warning("Could not end Langfuse generation: %s", exc)


def end_trace(trace, output: dict | None = None, level: str | None = None) -> None:
    if trace is None:
        return
    try:
        kwargs = {"output": output or {}}
        if level:
            kwargs["level"] = level
        trace.update(**kwargs)
    except Exception as exc:
        log.warning("Could not update Langfuse trace: %s", exc)


def score_trace(trace, name: str, value: float) -> None:
    if trace is None:
        return
    try:
        trace.score(name=name, value=float(value))
    except Exception as exc:
        log.debug("Could not add Langfuse score %s: %s", name, exc)


def flush_tracing() -> None:
    client = get_tracing_client()
    if client is None:
        return
    try:
        if hasattr(client, "flush"):
            client.flush(timeout=10.0)
    except Exception:
        try:
            client.flush(timeout=10.0)
        except Exception as exc:
            log.debug("Could not flush Langfuse tracing: %s", exc)


@contextmanager
def traced_stage(name: str, input_data: dict | None = None, metadata: dict | None = None) -> Iterator[object | None]:
    try:
        incident_id = current_incident_id("-")
        trace = start_trace(
            incident_id,
            f"stage-{name}",
            {**(metadata or {}), "stage": name, "incident_id": incident_id},
        ) if incident_id != "-" else None
        with trace_span(trace, name, input_data or {}) as span:
            yield span
    except Exception as exc:
        log.debug("Tracing stage %s failed: %s", name, exc)
        yield None


def annotate(trace, key: str, value: object) -> None:
    """Tiny optional tracing annotation; never affects pipeline behavior."""
    if trace is None:
        return
    try:
        if hasattr(trace, "update"):
            trace.update(metadata={key: value})
    except Exception:
        pass


def current_incident_id(default: str = "-") -> str:
    try:
        from shared.logging_ctx import incident_id_var as worker_var

        worker_id = worker_var.get()
        if worker_id and worker_id != "-":
            return worker_id
    except Exception:
        pass
    try:
        from shared.logging import incident_id_var as api_var

        api_id = api_var.get()
        if api_id and api_id != "-":
            return api_id
    except Exception:
        pass
    return default


def traceparent_sampled(value: str | bytes | None) -> bool | None:
    if isinstance(value, bytes):
        value = value.decode("ascii", errors="ignore")
    if not value:
        return None
    parts = value.strip().split("-")
    if len(parts) != 4:
        return None
    try:
        flags = int(parts[3], 16)
    except ValueError:
        return None
    return bool(flags & 1)
