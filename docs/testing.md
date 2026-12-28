# Testing Forge

Forge runs unit tests by default. Integration tests use a separate PostgreSQL database and Redis logical database. They delete test rows and downgrade the test schema, so configure and verify the isolated resources before running them.

## Prepare isolated services

Start the existing infrastructure with `docker compose up -d`. The examples below assume the Compose PostgreSQL administrator can create roles and databases. Check existing roles, database owners and grants before provisioning. Do not reuse a development password for the test role.

Open a PostgreSQL administrative session with `docker compose exec postgres psql -U forge -d postgres`. If the names are unused, run the following commands in psql. The database comment is independent of the application schema and survives an Alembic downgrade.

```sql
CREATE ROLE forge_test_user LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOINHERIT NOREPLICATION NOBYPASSRLS;
\password forge_test_user
CREATE DATABASE forge_test OWNER forge_test_user;
COMMENT ON DATABASE forge_test IS 'Forge isolated integration test database v1';
REVOKE CONNECT ON DATABASE forge_test FROM PUBLIC;
```

Enter a unique, securely generated test password at the psql prompt. The test role needs ownership of `forge_test` to create migration objects and must not inherit privileged roles.

The development database may grant CONNECT to PUBLIC by default. A direct revoke from the test role does not override a PUBLIC grant. Review all roles that rely on that access and obtain the database owner's approval before changing an existing database's permissions. Where approved, run the following as its owner. Confirm the development application's role retains access.

```sql
REVOKE CONNECT ON DATABASE forge FROM PUBLIC;
SELECT has_database_privilege('forge_test_user', 'forge', 'CONNECT');
SELECT datname, pg_get_userbyid(datdba), shobj_description(oid, 'pg_database')
FROM pg_database WHERE datname IN ('forge', 'forge_test');
```

The privilege query should return false. Inspect role memberships, schema and table grants as well. Database names and the marker alone are not permission boundaries.

Reserve Redis logical database 1 after checking that it is supported and not used by another application. For example, `docker compose exec redis redis-cli CONFIG GET databases` shows the configured count, and `docker compose exec redis redis-cli -n 1 DBSIZE` reports the current key count. Do not flush either database. A zero count does not establish exclusive ownership.

Create the local test environment with `cp .env.test.example .env.test`, restrict it with `chmod 600 .env.test`, and replace the password placeholder with the test role's password. Set the approved local hosts and ports if needed. The file is ignored by Git and must not contain development credentials. Test configuration uses the existing `POSTGRES_*` and `REDIS_*` settings. The guard currently accepts a loopback host, PostgreSQL port 5432, Redis port 6379, `forge_test`, `forge_test_user`, and Redis database 1.

Verify the setup with the focused safety tests below. Integration startup connects read-only to the test services and checks the actual identity and database marker before collection. `.env.test` is loaded by pytest integration mode, not automatically by the application or a normal Alembic command.

## Run tests

Run commands from the repository root. The following inventory is collection-only.

```bash
uv run --locked pytest --forge-inventory --collect-only -q
```

Unit and mocked-infrastructure tests are the default. Unit mode sets placeholder application connection settings before test-module imports and blocks socket connections. It needs neither service access nor `.env` or `.env.test`.

```bash
uv run --locked pytest --forge-mode=unit -m unit
```

Integration mode explicitly loads `.env.test`, verifies the test services and holds an exclusive local lock until pytest teardown. Select the required stages as follows.

```bash
uv run --locked pytest --forge-mode=integration -m "postgres and not redis and not docker"
uv run --locked pytest --forge-mode=integration -m "redis and not postgres"
uv run --locked pytest --forge-mode=integration -m "postgres and redis"
uv run --locked pytest --forge-mode=integration --forge-docker -m docker
uv run --locked pytest --forge-mode=integration --forge-docker
```

The final command includes the Docker test. When `--forge-docker` is omitted, collection fails if a Docker-marked test remains selected. To run all other tests without Docker, use `uv run --locked pytest --forge-mode=integration -m "not docker"`.

To check just the safety infrastructure, run the following in either mode. The integration variant also verifies the live test services.

```bash
uv run --locked pytest --forge-mode=unit backend/tests/test_test_safety.py backend/tests/test_postgres_guard.py backend/tests/test_redis_guard.py backend/tests/test_policy_guard.py
uv run --locked pytest --forge-mode=integration backend/tests/test_test_safety.py backend/tests/test_postgres_guard.py backend/tests/test_redis_guard.py backend/tests/test_policy_guard.py
```

`make test` runs the unit selection. `make test-integration` runs the non-Docker integration-mode selection, and `make test-full` explicitly includes Docker. `make check` runs lint and unit tests.

## Classification

Markers are registered in `pyproject.toml`. `unit` covers unit and mocked-infrastructure tests. `integration` identifies tests requiring services, with `postgres`, `redis` and `docker` identifying dependencies. Mixed tests receive multiple infrastructure markers. The collection policy checks each function against the reviewed inventory in `backend/tests/forge_test_inventory.py` and classifies fixture dependencies in `backend/tests/forge_test_policy.py`. Unknown modules, functions and contradictory classifications fail collection.

When adding a test, review the function and its transitive fixtures for direct and indirect infrastructure use, update the reviewed inventory and classification policy as needed, and add focused policy tests for new categories or fixture paths. A new fixture or a changed test body requires review even when the function name is already inventoried.

The verified baseline contains 290 unit or mocked tests, 132 PostgreSQL-only tests, eight Redis-only tests, nine PostgreSQL and Redis tests, and one PostgreSQL and Docker test, for 440 in total. These counts will change as Forge develops.

## Safety boundaries

PostgreSQL integration setup validates the actual connection's endpoint, database, session and current role, identity marker, role attributes and development-database access. SQLAlchemy checkout validation applies to test connections. The shared module-scoped migration fixture validates the supplied connection before upgrade and downgrade and passes that connection to Alembic through `Config.attributes`. Cleanup sessions are validated before table-wide deletes. Concurrency tests retain separate sessions. After the suite, Alembic's empty version table may remain in `forge_test`; application tables are downgraded.

Redis tests use a composition-based `GuardedRedis` wrapper with a captured UUID-based stream and group. Each allowed command validates its actual single connection, stream and relevant group. The interface supports ping, group creation, stream add and range, group read, acknowledgement, pending inspection, autoclaim, existence checks, exact-key deletion and close. Cleanup checks the captured key. Pipeline, transaction, Pub/Sub, scripting and raw-client APIs are not exposed through the supported interface. Test-created streams should be removed after teardown, although unrelated keys may exist in database 1.

The Docker test requires `--forge-docker`. It runs the existing `alpine:latest` workload with CPU and memory settings and removes the created container after execution. Unavailable Docker or an image-pull failure is a test failure. The test may pull the image if it is missing.

## Limitations

- Redis logical databases share a server and are not separate security boundaries. The Redis wrapper prevents accidental misuse through its supported interface, not arbitrary Python access to private objects.
- Redis connection checks rely on redis-py internals and need review when that dependency changes.
- The advisory `/tmp/forge-integration-suite.lock` serializes participating processes that share the same lock file. Other environments or non-participating processes can bypass it. Parallel pytest integration workers are unsupported.
- Abrupt termination may leave a Docker workload container. `alpine:latest` is mutable, and effective Docker CPU and memory limits were not independently inspected during the verified run.
- The normal Alembic CLI `current` command was verified against the test database. Default-path CLI upgrade and downgrade were not executed as part of the isolation verification.
- Development PostgreSQL tables and Redis database 0 were empty during preservation checks, so preservation of existing records or streams was not demonstrated.
- The verified 440-test run reported 28 warnings. Existing unrelated lint and formatting findings remain.
