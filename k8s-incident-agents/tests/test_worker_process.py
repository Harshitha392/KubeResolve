import json

from shared.config import settings
from shared.events import PipelineEvent
from shared.kafka import DLQ, process_message
from shared.schemas import Incident


class FakeProducer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, key=None, value=None, **kwargs):
        self.sent.append((topic, key, value))

    def flush(self, timeout=None):
        return 0


def _raw() -> bytes:
    inc = Incident(incident_id="t1", namespace="default", pod="p", events="OOMKilled", logs="")
    return PipelineEvent(incident=inc).model_dump_json().encode()


def test_success_publishes_downstream():
    producer = FakeProducer()
    process_message(_raw(), "t1", name="x", handler=lambda event: event, out_topic="out", producer=producer)
    assert [(topic, key) for topic, key, _ in producer.sent] == [("out", "t1")]


def test_failure_retries_then_dlq(monkeypatch):
    monkeypatch.setattr("shared.kafka.time.sleep", lambda seconds: None)
    calls = []

    def boom(event):
        calls.append(1)
        raise RuntimeError("ollama down")

    producer = FakeProducer()
    process_message(_raw(), "t1", name="planner", handler=boom, out_topic="out", producer=producer)
    assert len(calls) == settings.max_attempts
    assert producer.sent[0][0] == DLQ
    assert json.loads(producer.sent[0][2])["stage"] == "planner"


def test_publish_failure_does_not_rerun_handler(monkeypatch):
    monkeypatch.setattr("shared.kafka.time.sleep", lambda seconds: None)
    calls = []

    class FailingProducer(FakeProducer):
        def __init__(self):
            super().__init__()
            self.attempts = 0

        def flush(self, timeout=None):
            self.attempts += 1
            return 1

    def handler(event):
        calls.append(1)
        return event

    producer = FailingProducer()
    process_message(_raw(), "t1", name="retriever", handler=handler, out_topic="out", producer=producer)
    assert len(calls) == 1
    assert producer.attempts == settings.max_attempts


def test_poison_message_goes_to_dlq():
    producer = FakeProducer()
    process_message(b"not json", "k", name="x", handler=lambda event: event, out_topic="out", producer=producer)
    assert producer.sent[0][0] == DLQ
