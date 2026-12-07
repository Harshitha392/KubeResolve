from services.agents.planner import plan
from shared.events import PipelineEvent
from shared.kafka import PLANNED, RETRIEVED, run_worker
from shared.logging_ctx import setup_logging


def handle(event: PipelineEvent) -> PipelineEvent:
    out = plan({
        "incident": event.incident,
        "incident_type": event.incident_type,
        "hits": event.hits or [],
    })
    return event.model_copy(update={"plan": out["plan"]})


if __name__ == "__main__":
    setup_logging("planner")
    run_worker(name="planner", in_topic=RETRIEVED, out_topic=PLANNED, handler=handle)
