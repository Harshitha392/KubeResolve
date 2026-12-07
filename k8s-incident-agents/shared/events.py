from pydantic import BaseModel

from shared.schemas import Incident, IncidentType, RemediationPlan, RunbookHit


class PipelineEvent(BaseModel):
    incident: Incident
    incident_type: IncidentType | None = None
    hits: list[RunbookHit] | None = None
    plan: RemediationPlan | None = None


class DeadLetter(BaseModel):
    incident_id: str
    stage: str
    error: str
    event: dict
