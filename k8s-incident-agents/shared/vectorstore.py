import logging
import time

import httpx
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, VectorParams

from shared.config import settings

logger = logging.getLogger(__name__)
COLLECTION = "k8s_runbooks"


def get_vectorstore() -> QdrantClient:
    return QdrantClient(url=settings.qdrant_url)


def embed(text: str) -> list[float]:
    last_error = None
    for attempt in range(2):
        try:
            response = httpx.post(
                f"{settings.ollama_url}/api/embed",
                json={"model": settings.embedding_model, "input": text},
                timeout=300,
            )
            response.raise_for_status()
            embeddings = response.json().get("embeddings")
            if not embeddings:
                raise RuntimeError("Ollama returned no embeddings")
            return embeddings[0]
        except (httpx.HTTPError, RuntimeError) as exc:
            last_error = exc
            logger.warning("Ollama embedding attempt %d failed", attempt + 1)
            if attempt == 0:
                time.sleep(1)
    raise RuntimeError(
        "Ollama embedding service unavailable; run make pull-models if the model is missing"
    ) from last_error


def ensure_collection(client: QdrantClient, size: int) -> None:
    if not client.collection_exists(COLLECTION):
        client.create_collection(
            collection_name=COLLECTION,
            vectors_config=VectorParams(size=size, distance=Distance.COSINE),
        )


def search(query: str, k: int = 3) -> list:
    try:
        client = get_vectorstore()
        if not client.collection_exists(COLLECTION):
            raise RuntimeError(
                "Qdrant runbook collection 'k8s_runbooks' is missing; run make ingest"
            )
        count = client.count(collection_name=COLLECTION, exact=True).count
        if count == 0:
            raise RuntimeError(
                "Qdrant runbook collection 'k8s_runbooks' is empty; run make ingest"
            )
        vector = embed(query)
        results = client.query_points(COLLECTION, query=vector, limit=k).points
        return [
            type("Document", (), {
                "page_content": result.payload.get("text", "") if result.payload else "",
                "metadata": result.payload or {},
                "score": getattr(result, "score", 0.0),
            })()
            for result in results
        ]
    except RuntimeError:
        logger.exception("Runbook search failed")
        raise
    except Exception as exc:
        logger.exception("Runbook search failed")
        raise RuntimeError("Runbook search unavailable") from exc
