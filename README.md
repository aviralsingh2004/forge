# Forge

Forge is a learning-focused distributed job scheduling and execution platform.
The control plane uses PostgreSQL as its source of truth, Redis Streams as the
scheduling event mechanism, and push-based workers for execution.

## Local setup

Install Python 3.12 or later, `uv`, Docker and Docker Compose. Copy
`.env.example` to `.env`, then run:

```bash
uv sync
docker compose up -d
uv run --locked pytest --forge-mode=unit -m unit
```

The default `make test` target runs unit and mocked-infrastructure tests.
Integration tests require a separately provisioned test database and Redis
logical database. See [Testing Forge](docs/testing.md) for setup, safety
boundaries and the complete set of test commands.

## Database migrations

With the intended development database configured, run:

```bash
uv run alembic upgrade head
```

PostgreSQL remains the authoritative store. Kubernetes, RabbitMQ, Kafka and
adaptive scheduling are outside the v0.1 scope.
