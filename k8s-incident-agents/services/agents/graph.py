from langgraph.graph import END, START, StateGraph

from services.agents.classifier import classify
from services.agents.planner import plan
from services.agents.retriever import retrieve
from services.agents.state import AgentState


def build_graph():
    g = StateGraph(AgentState)
    g.add_node("classify", classify)
    g.add_node("retrieve", retrieve)
    g.add_node("plan", plan)
    g.add_edge(START, "classify")
    g.add_edge("classify", "retrieve")
    g.add_edge("retrieve", "plan")
    g.add_edge("plan", END)
    return g.compile()


graph = build_graph()
