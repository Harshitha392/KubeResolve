from typing import TypedDict

from shared.schemas import Incident, IncidentType, RemediationPlan, RunbookHit


class AgentState(TypedDict, total=False):
    incident: Incident
    incident_type: IncidentType
    hits: list[RunbookHit]
    plan: RemediationPlan
