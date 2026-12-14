from services.agents.classifier import classify
from shared.events import PipelineEvent
from shared.kafka import CLASSIFIED, RAW, run_worker
from shared.logging_ctx import setup_logging
from shared.tracing import traced_stage


def handle(event: PipelineEvent) -> PipelineEvent:
    with traced_stage("classify", {"incident_id": event.incident.incident_id}):
        out = classify({"incident": event.incident})
        return event.model_copy(update={"incident_type": out["incident_type"]})


if __name__ == "__main__":
    setup_logging("classifier")
    run_worker(name="classifier", in_topic=RAW, out_topic=CLASSIFIED, handler=handle)
