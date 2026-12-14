.PHONY: up pull-models ingest api test test-integration eval topics worker-classifier worker-retriever worker-planner dlq lag replay-dlq

up:
	APP_RELEASE=$$(git rev-parse --short HEAD) docker compose up -d

pull-models:
	docker compose exec ollama ollama pull nomic-embed-text
	docker compose exec ollama ollama pull llama3.1:8b

ingest:
	uv run python -m scripts.ingest_runbooks

api:
	uv run uvicorn services.api.main:app --reload --port 8000

test:
	uv run pytest -q -m "not integration"

test-integration:
	uv run pytest -q -m integration

eval:
	uv run python -m scripts.eval_incidents

topics:
	-docker compose exec redpanda rpk topic create incidents.raw incidents.classified incidents.retrieved incidents.planned incidents.dlq -p 3 -r 1

worker-classifier:
	uv run python -m services.workers.classifier_worker

worker-retriever:
	uv run python -m services.workers.retriever_worker

worker-planner:
	uv run python -m services.workers.planner_worker

dlq:
	docker compose exec redpanda rpk topic consume incidents.dlq -n 5

lag:
	docker compose exec redpanda rpk group describe classifier-group retriever-group planner-group

replay-dlq:
	uv run python -m scripts.replay_dlq
