import logging
import signal
import threading
import time
from typing import Callable

from confluent_kafka import Consumer, KafkaError, Producer

from shared.config import settings
from shared.events import DeadLetter, PipelineEvent
from shared.logging_ctx import incident_id_var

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


def publish(producer, topic: str, event, key: str) -> None:
    errors: list = []

    def _on_delivery(err, _msg):
        if err:
            errors.append(err)

    producer.produce(topic, key=key, value=event.model_dump_json().encode(), on_delivery=_on_delivery)
    remaining = producer.flush(15)
    if errors or remaining:
        raise RuntimeError(f"publish to {topic} failed: {errors or 'flush timeout'}")


def process_message(raw: bytes, key: str, *, name: str, handler: Callable, out_topic: str, producer) -> None:
    try:
        event = PipelineEvent.model_validate_json(raw)
    except Exception as exc:
        log.error("%s: unparseable message key=%s: %s", name, key, exc)
        publish(producer, DLQ, DeadLetter(
            incident_id=key or "unknown", stage=name, error=f"invalid message: {exc}",
            event={"raw": raw.decode(errors="replace")},
        ), key=key or "unknown")
        return

    incident_id = event.incident.incident_id
    token = incident_id_var.set(incident_id)
    try:
        last_error = ""
        result = None
        for attempt in range(1, settings.max_attempts + 1):
            try:
                if result is None:
                    result = handler(event)
                publish(producer, out_topic, result, key=incident_id)
                log.info("%s: done", name)
                return
            except Exception as exc:
                last_error = str(exc)
                log.warning("%s: attempt %d/%d failed: %s", name, attempt, settings.max_attempts, exc)
                if attempt < settings.max_attempts:
                    time.sleep(2 ** attempt)
        publish(producer, DLQ, DeadLetter(
            incident_id=incident_id, stage=name, error=last_error,
            event=event.model_dump(mode="json"),
        ), key=incident_id)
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
        while not stop.is_set():
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("%s: consumer error: %s", name, msg.error())
                continue
            key = msg.key().decode() if msg.key() else ""
            process_message(msg.value(), key, name=name, handler=handler, out_topic=out_topic, producer=producer)
            consumer.commit(message=msg, asynchronous=False)
    finally:
        producer.flush(5)
        consumer.close()
