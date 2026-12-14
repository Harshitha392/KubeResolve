# K8s Incident Agents

A local Kubernetes incident diagnosis service built with FastAPI, LangGraph, Ollama, and Qdrant.

The service classifies pod incidents, retrieves relevant runbook sections, and produces a structured remediation plan through either a synchronous API or a decoupled worker pipeline.

## What It Includes

- Rule-first incident classification with ordered keyword rules and Ollama JSON fallback
- Qdrant server retrieval using Ollama embeddings
- LangGraph pipeline: Classifier → Retriever → Planner
- Runtime risk, confidence, and weak-retrieval safeguards
- FastAPI endpoints and Swagger documentation
- Unit tests that mock infrastructure and integration tests that require Docker services
- Decoupled Redpanda worker pipeline with Redis status projection
- Optional Langfuse tracing correlated by incident ID

## Requirements

- Python 3.11+
- uv
- Docker with Docker Compose
- Ollama models: `llama3.1:8b` and `nomic-embed-text`
- Optional: Langfuse public/secret keys and host for distributed tracing

## Setup

```bash
uv sync
cp .env.example .env
make up
make pull-models
make ingest
make api
```

Docker Compose starts Ollama, Qdrant, and the API. The API is available at `http://localhost:8000`; Swagger is at `http://localhost:8000/docs`.

## Configuration

```dotenv
OLLAMA_URL=http://localhost:11434
CHAT_MODEL=llama3.1:8b
EMBEDDING_MODEL=nomic-embed-text
QDRANT_URL=http://localhost:6333
RETRIEVAL_SKIP_THRESHOLD=0.40
RETRIEVAL_WEAK_THRESHOLD=0.65
```

The threshold values are starting points measured through the eval set; they should not be treated as universal constants.

## Docker Compose

Compose runs Qdrant with `qdrant_data`, Ollama with `ollama_data`, healthchecks for both dependencies, and the uv-built API container. Missing Ollama models return an instruction to run `make pull-models`.

## Run Commands

```bash
make up
make pull-models
make ingest
make api
make test
make test-integration
make eval
```

## API

- `GET /health` liveness
- `GET /ready` dependency readiness
- `POST /diagnose`
- `POST /incident` compatibility endpoint

`/incident` generates an incident ID when absent and builds the same `Incident` model used by `/diagnose`, so both endpoints execute one LangGraph code path.

## Safety and Retrieval

- Logs are escaped and wrapped in `<incident_logs>` delimiters.
- Delimiters are a hint only; executable command risk is enforced in code.
- Below `RETRIEVAL_SKIP_THRESHOLD`, the planner returns confidence `0.0` without calling Ollama.
- Between skip and weak thresholds, Ollama may run but confidence is capped at `0.29`.
- Shell metacharacters, malformed commands, and non-kubectl commands are not low risk.
- Delete, drain, cordon, and taint operations are high risk.

## Classification Order

Rules run from most specific to least specific:

1. ConfigMap, Secret, or `CreateContainerConfigError`
2. OOMKilled
3. ImagePullBackOff
4. Readiness probe failure
5. FailedScheduling or unschedulable resources
6. NodeNotReady
7. CrashLoopBackOff

The bare word `pending` is not used as a rule.

## Runbooks and Ingestion

Runbooks are Markdown files in `runbooks/`. Ingestion chunks sections first, splits oversized sections, creates Ollama embeddings, and uses deterministic UUID5 Qdrant point IDs.

Supported types include OOMKilled, CrashLoopBackOff, ImagePullBackOff, Pending, ReadinessProbeFailed, MissingConfig, and NodeNotReady.

## Logging

A `contextvars.ContextVar` carries `incident_id`; a logging filter attaches it to every log record and the context is reset after the request.

## Testing and Evaluation

```bash
make test
make test-integration
make eval
```

Fast unit tests mock Ollama. Integration tests require live Docker services.

`tests/eval/incidents.jsonl` contains 18 labeled incidents, including vague and Unknown cases. Hit@3 means the expected runbook is among the first three source hits.

## Dependency Management

```bash
uv add <package>
uv sync
```

Dependencies are in `pyproject.toml`; `uv.lock` is committed.

## Event-Driven Pipeline

The pipeline decouples processing with Redpanda and Redis while keeping `/diagnose` synchronous.

```text
POST /incidents → incidents.raw → classifier → incidents.classified
→ retriever → incidents.retrieved → planner → incidents.planned
GET /incidents/{id} ← Redis ← API results consumer
```

### Kafka and Redis Configuration

```dotenv
KAFKA_BOOTSTRAP=localhost:9092
REDIS_URL=redis://localhost:6379/0
MAX_ATTEMPTS=3
```

Docker Compose uses `redpanda:29092` and `redis://redis:6379/0`.

### Commands

```bash
make up
make topics
make ingest
make worker-classifier
make worker-retriever
make worker-planner
make dlq
make lag
```

### Setup

```bash
make up
make topics
make pull-models
make ingest
```

Start the API and workers with Docker Compose, or run them locally with `.env` using:

```bash
make api
make worker-classifier
make worker-retriever
make worker-planner
```

For local workers, use `KAFKA_BOOTSTRAP=localhost:9092` and `REDIS_URL=redis://localhost:6379/0`.

### Async API

- `POST /incidents` returns HTTP 202 and publishes the incident.
- `GET /incidents/{incident_id}` returns `queued`, `classified`, `retrieved`, `done`, or `failed`.
- Re-submitting the same ID returns `already_submitted` without another publish.
- Worker failures are retried 3 times, then sent to `incidents.dlq`.

## Distributed Tracing

Langfuse tracing is optional and disabled by default. When enabled, `incident_id` is used as the trace ID so synchronous diagnosis and the API, classifier, retriever, planner, projection, retry, and DLQ observations stay correlated.

```dotenv
LANGFUSE_ENABLED=true
LANGFUSE_PUBLIC_KEY=pk-lf-...
LANGFUSE_SECRET_KEY=sk-lf-...
LANGFUSE_HOST=https://cloud.langfuse.com
LANGFUSE_CAPTURE_CONTENT=false
LANGFUSE_CAPTURE_MAX_CHARS=4000
LANGFUSE_SAMPLE_RATE=1.0
OLLAMA_NUM_PARALLEL=1
```

Tracing is not a runtime dependency for diagnosis. Missing credentials, an unavailable tracing service, or SDK errors must not alter incident processing results. Tracing data should be flushed during API and worker shutdown.

## Prototype Deployment and Capacity

This repository is a deployable mini prototype, not an autoscaling production SaaS:

- Deploy locally with Docker Compose or on a Docker-compatible host.
- Scale each worker with `docker compose up -d --scale classifier=3 --scale retriever=3 --scale planner=3`.
- Incident keys use `incident_id`, and topics have 3 partitions, so one incident remains ordered and partitions can be shared.
- Redis status TTL is 24 hours; Kafka and broker volumes persist state.
- `/health` is liveness, `/ready` verifies Redis and is suitable for container readiness checks.
- The prototype has no authentication or public TLS termination. Put it behind an authenticated reverse proxy or add API authentication before internet exposure.
- The current Compose resources are a laptop/server baseline: 1 Redpanda replica, 1 Redis replica, and one Ollama process. Capacity must be load-tested on the target CPU/GPU.
- Measured baseline load claims are not included. Report throughput and latency only after a benchmark records submissions/sec, p50/p95/p99 latency, planner concurrency, model hardware, and infrastructure limits.

## Operational Hardening

- Incident `events` and `logs` are limited to 20,000 characters and oversized API input returns 422.
- Redis status writes use one Lua script that ranks, merges, and writes atomically.
- Redis is append-only and persisted with `redis_data`; restarting Redis preserves status records until TTL expiry.
- Workers touch heartbeat files and have 300-second stop grace periods.
- API and worker shutdown flushes queued work and tracing observations.
- The API container runs as non-root.
- `OLLAMA_NUM_PARALLEL` is configurable and should be set intentionally for shared Ollama capacity.

## Dependency Management
