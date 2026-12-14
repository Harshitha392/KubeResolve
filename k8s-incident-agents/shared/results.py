import json

import redis

from shared.config import settings

_r = redis.Redis.from_url(settings.redis_url, decode_responses=True)

RANK = {"queued": 0, "classified": 1, "retrieved": 2, "failed": 3, "done": 4}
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
    script = _r.register_script(
        """
local raw = redis.call('GET', KEYS[1])
local doc
if raw then
    doc = cjson.decode(raw)
else
    doc = {incident_id = ARGV[1], status = 'queued'}
end
local rank = {queued = 0, classified = 1, retrieved = 2, failed = 3, done = 4}
if rank[ARGV[2]] < rank[doc.status] then
    return 0
end
local update = cjson.decode(ARGV[3])
for key, value in pairs(update) do
    doc[key] = value
end
doc.status = ARGV[2]
redis.call('SET', KEYS[1], cjson.encode(doc), 'EX', ARGV[4])
return 1
"""
    )
    try:
        script(keys=[_key(incident_id)], args=[incident_id, status, json.dumps(data), TTL])
    except Exception:
        doc = get(incident_id) or {"incident_id": incident_id, "status": "queued"}
        if RANK[status] < RANK[doc["status"]]:
            return
        doc.update(data)
        doc["status"] = status
        _r.set(_key(incident_id), json.dumps(doc), ex=TTL)


def ping() -> bool:
    return bool(_r.ping())
