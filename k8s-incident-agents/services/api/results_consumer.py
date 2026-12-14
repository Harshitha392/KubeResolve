import logging
import threading

from confluent_kafka import Consumer

from shared import results
from shared.config import settings
from shared.events import DeadLetter, PipelineEvent
from shared.kafka import CLASSIFIED, DLQ, PLANNED, RETRIEVED
from shared.tracing import end_trace, flush_tracing, start_trace, trace_span

log = logging.getLogger(__name__)


def _apply(topic: str, value: bytes) -> None:
    if topic == DLQ:
        dl = DeadLetter.model_validate_json(value)
        trace = start_trace(dl.incident_id, "dlq-result", {"stage": dl.stage})
        with trace_span(trace, "redis-failed-status", {"stage": dl.stage, "topic": DLQ}):
            results.advance(dl.incident_id, "failed", {"error": f"{dl.stage}: {dl.error}"})
        end_trace(trace, {"status": "failed", "stage": dl.stage, "error": dl.error}, level="ERROR")
        flush_tracing()
        return

    ev = PipelineEvent.model_validate_json(value)
    incident_id = ev.incident.incident_id
    incident_type = ev.incident_type.value if ev.incident_type else None
    hits = [hit.model_dump(mode="json") for hit in ev.hits or []]
    trace = start_trace(incident_id, "results-projection", {"topic": topic})

    with trace_span(trace, topic, {"incident_type": incident_type}):
        if topic == CLASSIFIED:
            results.advance(incident_id, "classified", {"incident_type": incident_type})
        elif topic == RETRIEVED:
            results.advance(incident_id, "retrieved", {"hits": hits})
        elif topic == PLANNED:
            results.advance(incident_id, "done", {
                "incident_type": incident_type,
                "hits": hits,
                "plan": ev.plan.model_dump(mode="json") if ev.plan else None,
            })

    end_trace(trace, {"status": "projected", "topic": topic})
    flush_tracing()


def run_results_consumer(stop: threading.Event) -> None:
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": "api-results",
        "enable.auto.commit": True,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([CLASSIFIED, RETRIEVED, PLANNED, DLQ])
    try:
        while not stop.is_set():
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            try:
                _apply(msg.topic(), msg.value())
            except Exception:
                log.exception("results projection failed for topic %s", msg.topic())
    finally:
        consumer.close()
