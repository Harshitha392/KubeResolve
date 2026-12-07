import json

import redis

from shared.config import settings

_r = redis.Redis.from_url(settings.redis_url, decode_responses=True)

RANK = {"queued": 0, "classified": 1, "retrieved": 2, "done": 3, "failed": 3}
TTL = 86_400


def _key(incident_id: str) -> str:
    return f"incident:{incident_id}"


def get(incident_id: str) -> dict | None:
    raw = _r.get(_key(incident_id))
    return json.loads(raw) if raw else None


def put_queued(incident_id: str) -> bool:
    doc = {"incident_id": incident_id, "status": "queued"}
    return bool(_r.set(_key(incident_id), json.dumps(doc), nx=True, ex=TTL))


def discard(incident_id: str) -> None:
    _r.delete(_key(incident_id))


def advance(incident_id: str, status: str, data: dict) -> None:
    doc = get(incident_id) or {"incident_id": incident_id, "status": "queued"}
    if RANK[status] < RANK[doc["status"]]:
        return
    doc.update(data)
    doc["status"] = status
    _r.set(_key(incident_id), json.dumps(doc), ex=TTL)
