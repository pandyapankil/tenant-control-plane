.PHONY: up down logs check test lint format security

up:
	docker compose up -d --build

down:
	docker compose down -v

logs:
	docker compose logs -f

check:
	docker compose --profile test run --rm --build test-runner

test:
	docker compose --profile test run --rm test-runner pytest -v

lint:
	docker compose --profile test run --rm test-runner ruff check src tests

format:
	uv run ruff format src tests

security:
	docker compose --profile test run --rm test-runner bandit -r src -c pyproject.toml
