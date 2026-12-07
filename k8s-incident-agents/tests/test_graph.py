import pytest

from services.agents.graph import graph
from shared.schemas import Incident, IncidentType


@pytest.mark.integration
def test_oom_incident_end_to_end():
    inc = Incident(
        incident_id="t1",
        namespace="payments",
        pod="checkout-7d9f",
        events="Last State: Terminated Reason: OOMKilled Exit Code: 137",
        logs="java.lang.OutOfMemoryError: Java heap space",
    )
    out = graph.invoke({"incident": inc})
    assert out["incident_type"] == IncidentType.OOM_KILLED
    assert out["hits"][0].source == "oomkilled"
    assert len(out["plan"].steps) > 0
