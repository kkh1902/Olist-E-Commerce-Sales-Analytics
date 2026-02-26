.PHONY: up-dev up-prod test-dag-imports

up-dev:
	docker compose -f docker-compose.yaml -f docker-compose.dev.yaml --env-file .env.dev up -d

up-prod:
	docker compose -f docker-compose.yaml -f docker-compose.prod.yaml --env-file .env.prod up -d

test-dag-imports:
	docker compose -f docker-compose.yaml -f docker-compose.dev.yaml --env-file .env.dev exec airflow-apiserver pytest -q /opt/airflow/tests/test_dag_imports.py
