import logging
import threading
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request

from services.agents.graph import graph
from services.api.results_consumer import run_results_consumer
from shared import results
from shared.events import PipelineEvent
from shared.kafka import RAW, kafka_ready, make_producer, publish
from shared.logging import configure_logging, reset_incident_id, set_incident_id
from shared.schemas import (
    DiagnosisResponse,
    Incident,
    IncidentRequest,
)
from shared.tracing import end_trace, flush_tracing, make_traceparent, start_trace, trace_span

logger = logging.getLogger(__name__)
configure_logging()


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.producer = make_producer()
    try:
        results.ping()
    except Exception as exc:
        raise RuntimeError("Redis unavailable during API startup") from exc
    stop = threading.Event()
    thread = threading.Thread(target=run_results_consumer, args=(stop,), daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=5)
        app.state.producer.flush(5)
        flush_tracing()


app = FastAPI(title="K8s Incident Agents", version="0.1.0", lifespan=lifespan)


def run_diagnosis(incident: Incident) -> DiagnosisResponse:
    trace = start_trace(incident.incident_id, "synchronous-diagnosis", {"mode": "monolith", "execution_path": "sync"}, path="sync")
    try:
        with trace_span(trace, "langgraph-pipeline", {"incident_type": "pending"}):
            out = graph.invoke({"incident": incident})
        result = DiagnosisResponse(
            incident_id=incident.incident_id,
            incident_type=out["incident_type"],
            hits=out["hits"],
            plan=out["plan"],
        )
        end_trace(trace, result.model_dump(mode="json"))
        flush_tracing()
        return result
    except Exception as exc:
        end_trace(trace, {"status": "error", "error": str(exc)}, level="ERROR")
        flush_tracing()
        raise


def infrastructure_error(exc: RuntimeError) -> HTTPException:
    detail = str(exc)
    if "ollama" in detail.lower() or "model" in detail.lower():
        detail = f"{detail}. If Ollama models are missing, run make pull-models."
    return HTTPException(status_code=503, detail=detail)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/ready")
def ready():
    try:
        results.ping()
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Redis unavailable") from exc
    if not kafka_ready():
        raise HTTPException(status_code=503, detail="Kafka unavailable")
    return {"status": "ready"}


@app.post("/incident", response_model=DiagnosisResponse)
def incident(request: IncidentRequest):
    incident_id = str(uuid.uuid4())
    token = set_incident_id(incident_id)
    try:
        inc = Incident(
            incident_id=incident_id,
            namespace=request.namespace or "default",
            pod=request.pod_name or "unknown",
            events=request.symptom,
            logs="",
        )
        return run_diagnosis(inc)
    except RuntimeError as exc:
        logger.exception("Incident diagnosis failed incident_id=%s", incident_id)
        raise infrastructure_error(exc) from exc
    finally:
        reset_incident_id(token)


@app.post("/diagnose", response_model=DiagnosisResponse)
def diagnose_incident(incident: Incident):
    token = set_incident_id(incident.incident_id)
    try:
        return run_diagnosis(incident)
    except RuntimeError as exc:
        logger.exception("Incident diagnosis failed incident_id=%s", incident.incident_id)
        raise infrastructure_error(exc) from exc
    finally:
        reset_incident_id(token)


@app.post("/incidents", status_code=202)
def submit_incident(incident: Incident, request: Request):
    trace = start_trace(incident.incident_id, "async-submit", {"topic": RAW})
    try:
        is_new = results.put_queued(incident.incident_id)
        if is_new:
            try:
                with trace_span(trace, "publish-raw", {"topic": RAW, "incident_id": incident.incident_id}):
                    publish(
                        request.app.state.producer,
                        RAW,
                        PipelineEvent(incident=incident),
                        key=incident.incident_id,
                        headers=make_traceparent(incident.incident_id),
                    )
            except Exception:
                results.discard(incident.incident_id)
                raise
        status = "queued" if is_new else "already_submitted"
        end_trace(trace, {"status": status})
        flush_tracing()
        return {"incident_id": incident.incident_id, "status": status}
    except Exception as exc:
        end_trace(trace, {"status": "error", "error": str(exc)}, level="ERROR")
        flush_tracing()
        logger.exception("submit failed")
        raise HTTPException(status_code=503, detail="Kafka or Redis unavailable") from exc


@app.get("/incidents/{incident_id}")
def get_incident(incident_id: str):
    try:
        doc = results.get(incident_id)
    except Exception as exc:
        logger.exception("incident status lookup failed")
        raise HTTPException(status_code=503, detail="Redis unavailable") from exc
    if doc is None:
        raise HTTPException(status_code=404, detail="unknown incident_id")
    return doc
