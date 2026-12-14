from unittest.mock import patch

from services.agents.classifier import classify
from services.agents.planner import enforce_risk, plan
from shared.schemas import Incident, IncidentType, RemediationPlan, RemediationStep, RunbookHit


def incident(events="", logs=""):
    return Incident(
        incident_id="unit-1",
        namespace="payments",
        pod="checkout-7d9f",
        events=events,
        logs=logs,
    )


def test_classifier_keyword_rule():
    state = {"incident": incident(events="OOMKilled exit code 137")}
    assert classify(state)["incident_type"] == IncidentType.OOM_KILLED


def test_classifier_malformed_json_returns_unknown():
    with patch("services.agents.classifier.chat", return_value="not-json"):
        result = classify({"incident": incident(events="Application entered a failure state")})
    assert result["incident_type"] == IncidentType.UNKNOWN


def test_planner_falls_back_without_hits():
    result = plan({"incident": incident(), "incident_type": IncidentType.OOM_KILLED, "hits": []})
    assert result["plan"].confidence == 0.0
    assert result["plan"].steps == []


def test_planner_fallback_on_bad_llm_output():
    hit = RunbookHit(source="oomkilled", section="Remediation", text="Use memory limits", score=0.9)
    with patch("services.agents.planner.chat", return_value="not-json"):
        result = plan({
            "incident": incident(events="OOMKilled"),
            "incident_type": IncidentType.OOM_KILLED,
            "hits": [hit],
        })
    assert result["plan"].root_cause == "Could not retrieve or parse model output"
    assert result["plan"].confidence == 0.0


def test_mutating_kubectl_command_is_not_low_risk():
    step = RemediationStep(description="Apply resource limits", command="kubectl set resources deployment checkout", risk="low")
    assert enforce_risk(step).risk == "medium"


def test_delete_command_is_high_risk():
    step = RemediationStep(description="Delete pod", command="kubectl delete pod checkout", risk="medium")
    assert enforce_risk(step).risk == "high"


def test_namespaced_delete_is_high_risk():
    step = RemediationStep(description="Delete pod", command="kubectl -n payments delete pod checkout", risk="low")
    assert enforce_risk(step).risk == "high"


def test_namespaced_get_stays_low_risk():
    step = RemediationStep(description="Get pods", command="kubectl -n payments get pods", risk="low")
    assert enforce_risk(step).risk == "low"


def test_shell_metacharacters_are_high_risk():
    step = RemediationStep(description="Inspect pods", command="kubectl get pods; rm -rf /", risk="low")
    assert enforce_risk(step).risk == "high"


def test_non_kubectl_command_is_high_risk():
    step = RemediationStep(description="Run cleanup", command="rm -rf /tmp/cache", risk="low")
    assert enforce_risk(step).risk == "high"


def test_classifier_specific_rules_win_over_crashloop():
    state = {"incident": incident(events="CrashLoopBackOff CreateContainerConfigError: secret database-credentials not found")}
    assert classify(state)["incident_type"] == IncidentType.CONFIG


def test_classifier_keyword_priority_is_specific_first():
    state = {"incident": incident(events="OOMKilled but container also has ImagePullBackOff")}
    assert classify(state)["incident_type"] == IncidentType.OOM_KILLED


def test_planner_caps_weak_match_confidence():
    hit = RunbookHit(source="oomkilled", section="Symptoms", text="memory pressure", score=0.50)
    with patch("services.agents.planner.chat", return_value='{"root_cause":"possible memory pressure","confidence":0.95,"steps":[]}'):
        result = plan({
            "incident": incident(events="OOMKilled"),
            "incident_type": IncidentType.OOM_KILLED,
            "hits": [hit],
        })
    assert result["plan"].confidence == 0.29


def test_planner_clamps_confidence():
    hit = RunbookHit(source="oomkilled", section="Symptoms", text="memory pressure", score=0.90)
    with patch("services.agents.planner.chat", return_value='{"root_cause":"memory pressure","confidence":2.0,"steps":[]}'):
        result = plan({
            "incident": incident(events="OOMKilled"),
            "incident_type": IncidentType.OOM_KILLED,
            "hits": [hit],
        })
    assert result["plan"].confidence == 1.0


def test_planner_skips_low_retrieval_match():
    hit = RunbookHit(source="oomkilled", section="Symptoms", text="unrelated", score=0.10)
    with patch("services.agents.planner.chat") as mocked_chat:
        result = plan({
            "incident": incident(events="OOMKilled"),
            "incident_type": IncidentType.OOM_KILLED,
            "hits": [hit],
        })
    mocked_chat.assert_not_called()
    assert result["plan"].confidence == 0.0
    assert result["plan"].steps == []


def test_incident_rejects_oversized_logs():
    from pydantic import ValidationError

    try:
        Incident(incident_id="limits", namespace="default", pod="pod", events="", logs="x" * 20_001)
        raise AssertionError("oversized logs should fail")
    except ValidationError:
        pass


def test_incident_rejects_oversized_events():
    from pydantic import ValidationError

    try:
        Incident(incident_id="limits", namespace="default", pod="pod", events="x" * 20_001, logs="")
        raise AssertionError("oversized events should fail")
    except ValidationError:
        pass
