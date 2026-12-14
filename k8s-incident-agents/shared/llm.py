import logging
import time

import httpx

from shared.config import settings
from shared.tracing import (
    current_incident_id,
    end_generation,
    end_trace,
    start_generation,
    start_trace,
    captured_text,
)

logger = logging.getLogger(__name__)

SYSTEM_PROMPT = """You are a Kubernetes incident response assistant.
Use the supplied runbook context only when relevant. Be concise, operational, and
never claim that a destructive action succeeded. Return a diagnosis followed by
numbered suggested steps."""


def chat(prompt: str, system: str = "", json_mode: bool = False) -> str:
    incident_id = current_incident_id("-")
    trace = start_trace(incident_id, "ollama-chat", {"json_mode": json_mode}) if incident_id != "-" else None
    generation = start_generation(
        trace,
        "chat-completion",
        settings.chat_model,
        {"system": system, "prompt": prompt, "json_mode": json_mode},
    )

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
            payload_response = response.json()
            content = payload_response["message"]["content"]
            usage = {
                "prompt_tokens": payload_response.get("prompt_eval_count", 0),
                "completion_tokens": payload_response.get("eval_count", 0),
                "total_tokens": payload_response.get("prompt_eval_count", 0) + payload_response.get("eval_count", 0),
            }
            end_generation(generation, content, usage)
            end_trace(trace, {"status": "success"})
            return content
        except (httpx.HTTPError, KeyError, RuntimeError) as exc:
            last_error = exc
            logger.warning("Ollama chat attempt %d failed", attempt + 1)
            if attempt == 0:
                time.sleep(1)

    if isinstance(last_error, httpx.HTTPStatusError) and last_error.response.status_code == 404:
        error = f"Ollama chat model '{settings.chat_model}' is missing; run make pull-models"
        end_generation(generation, error)
        end_trace(trace, {"status": "error", "error": error}, level="ERROR")
        raise RuntimeError(error) from last_error

    error = "Ollama chat service unavailable; run make pull-models if the model is missing"
    end_generation(generation, error)
    end_trace(trace, {"status": "error", "error": error}, level="ERROR")
    raise RuntimeError(error) from last_error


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
