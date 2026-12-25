.PHONY: up down test lint verify csv

up: ## Build and start everything
	docker compose up --build

down: ## Stop and delete all data
	docker compose down -v

test: ## Unit and integration tests against throwaway PostgreSQL and Redis
	docker compose -f docker-compose.test.yml up -d --wait
	cd backend && uv run pytest -q; status=$$?; \
	docker compose -f ../docker-compose.test.yml down; exit $$status

lint:
	cd backend && uv run ruff check . && uv run ruff format --check . && uv run mypy

verify: ## End-to-end checks against the running stack, worker crashes included
	python3 scripts/verify.py

csv: ## Generate the 500k-row test file
	python3 scripts/generate_csv.py --rows 500000 --out payouts-500k.csv
