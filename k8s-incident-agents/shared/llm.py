import logging
import time

import httpx

from shared.config import settings

logger = logging.getLogger(__name__)

SYSTEM_PROMPT = """You are a Kubernetes incident response assistant.
Use the supplied runbook context only when relevant. Be concise, operational, and
never claim that a destructive action succeeded. Return a diagnosis followed by
numbered suggested steps."""


def chat(prompt: str, system: str = "", json_mode: bool = False) -> str:
    payload = {
        "model": settings.chat_model,
        "stream": False,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": prompt},
        ],
    }
    if json_mode:
        payload["format"] = "json"

    last_error = None
    for attempt in range(2):
        try:
            response = httpx.post(
                f"{settings.ollama_url}/api/chat",
                json=payload,
                timeout=300,
            )
            response.raise_for_status()
            return response.json()["message"]["content"]
        except (httpx.HTTPError, KeyError, RuntimeError) as exc:
            last_error = exc
            logger.warning("Ollama chat attempt %d failed", attempt + 1)
            if attempt == 0:
                time.sleep(1)

    if isinstance(last_error, httpx.HTTPStatusError) and last_error.response.status_code == 404:
        raise RuntimeError(
            f"Ollama chat model '{settings.chat_model}' is missing; run make pull-models"
        ) from last_error
    raise RuntimeError(
        "Ollama chat service unavailable; run make pull-models if the model is missing"
    ) from last_error


async def diagnose(symptom: str, context: str) -> dict:
    text = chat(
        f"Incident: {symptom}\n\nRelevant runbooks:\n{context}",
        SYSTEM_PROMPT,
    )
    return {
        "diagnosis": text,
        "suggested_steps": [
            line.strip("0123456789. ")
            for line in text.splitlines()
            if line.strip().startswith(tuple(str(n) for n in range(1, 10)))
        ],
    }
