.PHONY: up down lint test run-dag maintain ui

up:
	docker compose -f infra/docker/docker-compose.yml up -d

down:
	docker compose -f infra/docker/docker-compose.yml down

lint:
	uv run ruff check .
	uv run ruff format --check .

test:
	uv run pytest

run-dag:
	uv run python -m aegisflow.batch.pipeline_dag --with-maintenance

maintain:
	uv run python -m aegisflow.batch.maintenance

ui:
	uv run streamlit run src/aegisflow/serving/dashboard.py
