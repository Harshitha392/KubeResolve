from enum import Enum
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, Field, field_validator


class IncidentRequest(BaseModel):
    symptom: str = Field(..., min_length=3, description="Incident symptom or error")
    pod_name: str | None = None
    namespace: str | None = None


class IncidentResponse(BaseModel):
    diagnosis: str
    runbook_matches: list[str] = Field(default_factory=list)
    suggested_steps: list[str] = Field(default_factory=list)


class IncidentType(str, Enum):
    CRASH_LOOP = "CrashLoopBackOff"
    OOM_KILLED = "OOMKilled"
    IMAGE_PULL = "ImagePullBackOff"
    PENDING = "Pending"
    UNREADY = "ReadinessProbeFailed"
    CONFIG = "MissingConfig"
    NODE = "NodeNotReady"
    UNKNOWN = "Unknown"


class Incident(BaseModel):
    incident_id: str = Field(
        default_factory=lambda: uuid4().hex,
        pattern=r"^[A-Za-z0-9._:-]{1,128}$",
        min_length=1,
        max_length=128,
    )
    namespace: str = Field(default="default", max_length=253)
    pod: str = Field(default="unknown", max_length=253)
    events: str = Field(default="", max_length=20_000)
    logs: str = Field(default="", max_length=20_000)


class RunbookHit(BaseModel):
    source: str
    section: str = ""
    text: str
    score: float = 0.0


class RemediationStep(BaseModel):
    description: str
    command: str = ""
    risk: Literal["low", "medium", "high"] = "low"


class RemediationPlan(BaseModel):
    root_cause: str
    steps: list[RemediationStep]
    confidence: float = 0.0

    @field_validator("confidence")
    @classmethod
    def clamp_confidence(cls, value: float) -> float:
        return max(0.0, min(1.0, value))


class DiagnosisResponse(BaseModel):
    incident_id: str
    incident_type: IncidentType
    hits: list[RunbookHit]
    plan: RemediationPlan
