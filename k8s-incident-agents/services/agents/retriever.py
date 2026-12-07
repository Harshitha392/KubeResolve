from services.agents.state import AgentState
from shared.schemas import RunbookHit
from shared.vectorstore import search


def retrieve(state: AgentState) -> dict:
    inc = state["incident"]
    query = f"{state['incident_type'].value}\n{inc.events}\n{inc.logs[-800:]}"
    documents = search(query, k=3)
    hits = []
    for doc in documents:
        source = str(doc.metadata.get("source", ""))
        source = source.replace("\\", "/").rsplit("/", 1)[-1].removesuffix(".md")
        hits.append(RunbookHit(
            source=source,
            section=doc.metadata.get("section", ""),
            text=doc.page_content,
            score=float(getattr(doc, "score", 0.0)),
        ))
    return {"hits": hits}
