from services.agents.state import AgentState
from shared.schemas import RunbookHit
from shared.config import settings
from shared.vectorstore import search
from shared.tracing import captured_text, end_trace, score_trace, start_trace, trace_span


def retrieve(state: AgentState) -> dict:
    inc = state["incident"]
    query = f"{state['incident_type'].value}\n{inc.events}\n{inc.logs[-800:]}"
    iid = inc.incident_id
    trace = start_trace(iid, "retrieval-span", {"incident_id": iid})
    with trace_span(trace, "retrieve", {"query": captured_text(query)}):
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

        top_score = max((hit.score for hit in hits), default=0.0)
        if not hits or top_score < settings.retrieval_skip_threshold:
            band = "skip"
        elif top_score < settings.retrieval_weak_threshold:
            band = "weak"
        else:
            band = "normal"

        end_trace(trace, {
            "query": captured_text(query),
            "hit_sources": [hit.source for hit in hits],
            "hit_scores": [hit.score for hit in hits],
            "top_score": top_score,
            "band": band,
        })
        score_trace(trace, "top_retrieval_score", top_score)
        return {"hits": hits}
