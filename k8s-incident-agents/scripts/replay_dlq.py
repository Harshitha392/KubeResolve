import argparse
import json

from confluent_kafka import Consumer

from shared.config import settings
from shared.events import DeadLetter, PipelineEvent
from shared.kafka import CLASSIFIED, DLQ, RAW, RETRIEVED, make_producer, publish


STAGE_INPUTS = {
    "classifier": RAW,
    "retriever": CLASSIFIED,
    "planner": RETRIEVED,
}


def replay(dry_run: bool = False, incident_id: str | None = None, limit: int = 100) -> int:
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": "dlq-replay-admin",
        "enable.auto.commit": True,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([DLQ])
    producer = None if dry_run else make_producer()
    replayed = 0

    try:
        while replayed < limit:
            msg = consumer.poll(1.0)
            if msg is None:
                break
            if msg.error():
                continue

            try:
                dead = DeadLetter.model_validate_json(msg.value())
            except Exception:
                continue
            if incident_id and dead.incident_id != incident_id:
                continue

            input_topic = STAGE_INPUTS.get(dead.stage)
            if not input_topic:
                continue

            if set(dead.event) == {"raw"}:
                continue

            if dry_run:
                print(json.dumps({
                    "incident_id": dead.incident_id,
                    "stage": dead.stage,
                    "target_topic": input_topic,
                }))
            else:
                replay_event = PipelineEvent.model_validate(dead.event)
                replay_headers = dict(msg.headers() or [])
                publish(producer, input_topic, replay_event, key=dead.incident_id, headers=replay_headers)
                print(f"Replayed {dead.incident_id} to {input_topic}")
            replayed += 1
    finally:
        if producer:
            producer.flush(15)
        consumer.close()

    return replayed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Replay dead-lettered incidents")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--incident-id")
    parser.add_argument("--limit", type=int, default=100)
    args = parser.parse_args()
    print(f"Replayed {replay(args.dry_run, args.incident_id, args.limit)} messages")
