import json

from services.agents.state import AgentState
from shared.llm import chat
from shared.schemas import IncidentType

RULES = [
    (("createcontainerconfigerror", "configmap", "config map", "secret-not-found", "secret not found", "does not exist", "not found"), IncidentType.CONFIG),
    (("oomkilled", "exit code 137", "out of memory"), IncidentType.OOM_KILLED),
    (("imagepullbackoff", "errimagepull", "failed to pull image"), IncidentType.IMAGE_PULL),
    (("readiness probe failed", "readiness probe", "liveness probe"), IncidentType.UNREADY),
    (("failedscheduling", "unschedulable", "insufficient cpu", "insufficient memory", "nodes are available"), IncidentType.PENDING),
    (("nodenotready", "node is not ready", "node not ready"), IncidentType.NODE),
    (("crashloopbackoff", "back-off restarting failed container"), IncidentType.CRASH_LOOP),
]

SYSTEM = (
    "You classify Kubernetes incidents. Reply with JSON only: "
    '{"incident_type": "CrashLoopBackOff" | "OOMKilled" | "ImagePullBackOff" | '
    '"Pending" | "ReadinessProbeFailed" | "MissingConfig" | "NodeNotReady" | "Unknown"}'
)


def sanitize_logs(logs: str) -> str:
    return logs[-2000:].replace("</incident_logs>", "&lt;/incident_logs&gt;")


def classify(state: AgentState) -> dict:
    inc = state["incident"]
    blob = f"{inc.events}\n{inc.logs}".lower()

    for keywords, itype in RULES:
        if any(k in blob for k in keywords):
            return {"incident_type": itype}

    raw = chat(
        f"Events:\n{inc.events}\n\n"
        f"<incident_logs>\n{sanitize_logs(inc.logs)}\n</incident_logs>",
        SYSTEM,
        json_mode=True,
    )
    try:
        return {"incident_type": IncidentType(json.loads(raw)["incident_type"])}
    except (ValueError, KeyError, json.JSONDecodeError):
        return {"incident_type": IncidentType.UNKNOWN}
