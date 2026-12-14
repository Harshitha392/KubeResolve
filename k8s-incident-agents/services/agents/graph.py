from langgraph.graph import END, START, StateGraph
from shared.tracing import traced_stage

from services.agents.classifier import classify
from services.agents.planner import plan
from services.agents.retriever import retrieve
from services.agents.state import AgentState


def _traced(name, handler):
    def wrapped(state):
        with traced_stage(name, {"incident_id": state["incident"].incident_id}):
            return handler(state)

    return wrapped


def build_graph():
    g = StateGraph(AgentState)
    g.add_node("classify", _traced("classify", classify))
    g.add_node("retrieve", _traced("retrieve", retrieve))
    g.add_node("plan", _traced("plan", plan))
    g.add_edge(START, "classify")
    g.add_edge("classify", "retrieve")
    g.add_edge("retrieve", "plan")
    g.add_edge("plan", END)
    return g.compile()


graph = build_graph()
