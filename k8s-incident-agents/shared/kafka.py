import logging
import signal
import threading
import time
from pathlib import Path
from typing import Callable

from confluent_kafka import Consumer, KafkaError, Producer, admin

from shared.config import settings
from shared.events import DeadLetter, PipelineEvent
from shared.logging_ctx import incident_id_var
from shared.tracing import end_trace, flush_tracing, parse_traceparent, start_trace, trace_span, traceparent_sampled

log = logging.getLogger(__name__)

RAW = "incidents.raw"
CLASSIFIED = "incidents.classified"
RETRIEVED = "incidents.retrieved"
PLANNED = "incidents.planned"
DLQ = "incidents.dlq"


def make_producer() -> Producer:
    return Producer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "enable.idempotence": True,
        "acks": "all",
    })


def publish(producer, topic: str, event, key: str, headers: dict | None = None) -> None:
    errors: list = []

    def _on_delivery(err, _msg):
        if err:
            errors.append(err)

    producer.produce(topic, key=key, value=event.model_dump_json().encode(), headers=headers, on_delivery=_on_delivery)
    remaining = producer.flush(15)
    if errors or remaining:
        raise RuntimeError(f"publish to {topic} failed: {errors or 'flush timeout'}")


def process_message(raw: bytes, key: str, *, name: str, handler: Callable, out_topic: str, producer, headers: dict | None = None, partition: int | None = None, offset: int | None = None, stop: threading.Event | None = None, progress: list[float] | None = None) -> None:
    try:
        event = PipelineEvent.model_validate_json(raw)
    except Exception as exc:
        poison_id = key or "unknown"
        log.error("%s: unparseable message key=%s: %s", name, poison_id, exc)
        poison_trace = start_trace(poison_id, "worker-poison-message", {"stage": name})
        publish(producer, DLQ, DeadLetter(
            incident_id=poison_id, stage=name, error=f"invalid message: {exc}",
            event={"raw": raw.decode(errors="replace")},
        ), key=poison_id, headers=headers)
        end_trace(poison_trace, {"status": "failed", "stage": name, "error": str(exc)}, level="ERROR")
        flush_tracing()
        return

    incident_id = event.incident.incident_id
    token = incident_id_var.set(incident_id)
    traceparent_value = (headers or {}).get("traceparent")
    if isinstance(traceparent_value, bytes):
        traceparent_value = traceparent_value.decode("ascii", errors="replace")
    propagated_trace_id = parse_traceparent(traceparent_value)
    trace = start_trace(incident_id, f"worker-{name}", {
        "stage": name,
        "out_topic": out_topic,
        "traceparent": traceparent_value,
        "partition": partition,
        "offset": offset,
    }, trace_id=propagated_trace_id, sampled=traceparent_sampled(traceparent_value))
    try:
        last_error = ""
        result = None
        with trace_span(trace, name, {"out_topic": out_topic}):
            for attempt in range(1, settings.max_attempts + 1):
                if progress is not None:
                    progress[0] = time.monotonic()
                with trace_span(trace, f"attempt-{attempt}", {"attempt": attempt, "stage": name}) as attempt_span:
                    try:
                        if result is None:
                            result = handler(event)
                        publish(
                            producer,
                            out_topic,
                            result,
                            key=incident_id,
                            headers={"traceparent": traceparent_value} if traceparent_value else None,
                        )
                        log.info("%s: done", name)
                        if progress is not None:
                            progress[0] = time.monotonic()
                        end_trace(trace, {"status": "success", "stage": name, "attempt": attempt})
                        flush_tracing()
                        return
                    except Exception as exc:
                        last_error = str(exc)
                        if progress is not None:
                            progress[0] = time.monotonic()
                        log.warning("%s: attempt %d/%d failed: %s", name, attempt, settings.max_attempts, exc)
                        if attempt_span is not None:
                            try:
                                attempt_span.update(level="ERROR", status="failed", metadata={"error": last_error})
                            except Exception:
                                pass
                        if attempt < settings.max_attempts:
                            for _ in range(2 ** attempt):
                                if stop is not None and stop.is_set():
                                    return
                                time.sleep(1)

        with trace_span(trace, "dlq", {"stage": name, "error": last_error}):
            publish(producer, DLQ, DeadLetter(
                incident_id=incident_id, stage=name, error=last_error,
                event=event.model_dump(mode="json"),
            ), key=incident_id, headers={"traceparent": traceparent_value} if traceparent_value else None)
        end_trace(trace, {"status": "failed", "stage": name, "error": last_error}, level="ERROR")
        flush_tracing()
        log.error("%s: sent to DLQ", name)
    finally:
        incident_id_var.reset(token)


def run_worker(*, name: str, in_topic: str, out_topic: str, handler: Callable) -> None:
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": f"{name}-group",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "max.poll.interval.ms": 900_000,
    })
    producer = make_producer()
    consumer.subscribe([in_topic])
    log.info("%s worker started: %s -> %s", name, in_topic, out_topic)
    stop = threading.Event()

    def _request_stop(_signum, _frame):
        stop.set()

    signal.signal(signal.SIGTERM, _request_stop)
    signal.signal(signal.SIGINT, _request_stop)

    try:
        heartbeat = Path(f"/tmp/k8s-worker-{name}.heartbeat")
        last_progress = [time.monotonic()]

        def _heartbeat() -> None:
            while not stop.is_set():
                if time.monotonic() - last_progress[0] < 900:
                    heartbeat.touch()
                stop.wait(1.0)

        heartbeat_thread = threading.Thread(target=_heartbeat, daemon=True)
        heartbeat_thread.start()
        while not stop.is_set():
            msg = consumer.poll(1.0)
            last_progress[0] = time.monotonic()
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("%s: consumer error: %s", name, msg.error())
                continue
            key = msg.key().decode() if msg.key() else ""
            process_message(
                msg.value(), key,
                name=name,
                handler=handler,
                out_topic=out_topic,
                producer=producer,
                headers=dict(msg.headers() or []),
                partition=msg.partition(),
                offset=msg.offset(),
                stop=stop,
                progress=last_progress,
            )
            if not stop.is_set():
                consumer.commit(message=msg, asynchronous=False)
    finally:
        producer.flush(5)
        flush_tracing()
        consumer.close()


_kafka_ready_cache = {"at": 0.0, "ok": False}


def kafka_ready(timeout_seconds: float = 3.0) -> bool:
    now = time.monotonic()
    if now - _kafka_ready_cache["at"] < 3.0:
        return bool(_kafka_ready_cache["ok"])
    try:
        admin_client = admin.AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
        admin_client.list_topics(timeout=timeout_seconds)
        _kafka_ready_cache.update(at=now, ok=True)
    except Exception:
        _kafka_ready_cache.update(at=now, ok=False)
    return bool(_kafka_ready_cache["ok"])
