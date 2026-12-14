from services.agents.retriever import retrieve
from shared.events import PipelineEvent
from shared.kafka import CLASSIFIED, RETRIEVED, run_worker
from shared.logging_ctx import setup_logging
from shared.tracing import traced_stage


def handle(event: PipelineEvent) -> PipelineEvent:
    with traced_stage("retrieve", {"incident_id": event.incident.incident_id}):
        out = retrieve({"incident": event.incident, "incident_type": event.incident_type})
        return event.model_copy(update={"hits": out["hits"]})


if __name__ == "__main__":
    setup_logging("retriever")
    run_worker(name="retriever", in_topic=CLASSIFIED, out_topic=RETRIEVED, handler=handle)
