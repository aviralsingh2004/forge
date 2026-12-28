.PHONY: install lint format test test-integration test-full check pre-commit-upgrade services-up services-down

install:
	uv sync

lint:
	uv run ruff check .

format:
	uv run ruff format .

test:
	uv run --locked pytest --forge-mode=unit -m unit

test-integration:
	uv run --locked pytest --forge-mode=integration -m "not docker"

test-full:
	uv run --locked pytest --forge-mode=integration --forge-docker

check: lint test

pre-commit-upgrade:
	uv run pre-commit autoupdate

services-up:
	docker compose up -d

services-down:
	docker compose down
