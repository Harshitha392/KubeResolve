import json
from pathlib import Path

from services.agents.graph import graph


def evaluate(path: str = "tests/eval/incidents.jsonl") -> dict:
    rows = [json.loads(line) for line in Path(path).read_text(encoding="utf-8").splitlines() if line.strip()]
    if not rows:
        return {"classification_accuracy": 0.0, "retrieval_hit_at_3": 0.0, "count": 0}

    classification_correct = 0
    retrieval_correct = 0
    retrieval_count = 0

    for row in rows:
        from shared.schemas import Incident

        result = graph.invoke({"incident": Incident(
            incident_id=row["incident_id"],
            namespace=row["namespace"],
            pod=row["pod"],
            events=row["events"],
            logs=row["logs"],
        )})
        if result["incident_type"].value == row["expected_type"]:
            classification_correct += 1

        top_score = max((hit.score for hit in result["hits"]), default=0.0)
        expected_runbook = row.get("expected_runbook")
        hit_sources = [hit.source for hit in result["hits"][:3]]
        retrieved_correctly = expected_runbook is not None and expected_runbook in hit_sources

        if expected_runbook is not None:
            retrieval_count += 1
            if retrieved_correctly:
                retrieval_correct += 1

        print(
            f"{row['incident_id']} top_score={top_score:.4f} "
            f"runbook_correct={retrieved_correctly if expected_runbook is not None else 'excluded'}"
        )

    count = len(rows)
    return {
        "classification_accuracy": round(classification_correct / count, 3),
        "retrieval_hit_at_3": round(retrieval_correct / retrieval_count, 3) if retrieval_count else 0.0,
        "count": count,
    }


if __name__ == "__main__":
    print(json.dumps(evaluate(), indent=2))
