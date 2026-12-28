"""Safety checks for Forge's isolated test infrastructure."""

import ipaddress
import re
from pathlib import Path


class SafetyError(RuntimeError):
    """A test target is missing, unsafe, or cannot be verified."""


REQUIRED = (
    "POSTGRES_HOST",
    "POSTGRES_PORT",
    "POSTGRES_DB",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
    "REDIS_HOST",
    "REDIS_PORT",
    "REDIS_DB",
)
MARKER = "Forge isolated integration test database v1"


def _local_host(host):
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def load_test_config(path):
    """Read only the explicitly selected file; never consult process settings."""
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        raise SafetyError("Explicit .env.test is missing or unreadable") from exc
    values = {}
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise SafetyError("Invalid test configuration line")
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip()
        if key in values:
            raise SafetyError("Duplicate test configuration key")
        values[key] = value
    if any(not values.get(key) for key in REQUIRED):
        raise SafetyError("Missing required test connection configuration")
    if values["POSTGRES_DB"] != "forge_test" or values["POSTGRES_USER"] != "forge_test_user":
        raise SafetyError("Unexpected PostgreSQL database or role")
    if not _local_host(values["POSTGRES_HOST"]) or values["POSTGRES_PORT"] != "5432":
        raise SafetyError("Unexpected PostgreSQL endpoint")
    if not _local_host(values["REDIS_HOST"]) or values["REDIS_PORT"] != "6379":
        raise SafetyError("Unexpected Redis endpoint")
    if values["REDIS_DB"] != "1":
        raise SafetyError("Redis test database must be 1")
    return values


def validate_postgres_connection(connection):
    """Validate the actual open psycopg connection before a destructive operation."""
    info = connection.info
    if info.dbname != "forge_test" or info.user != "forge_test_user":
        raise SafetyError("Unexpected PostgreSQL connection identity")
    if not _local_host(info.host) or info.port != 5432:
        raise SafetyError("Unexpected PostgreSQL connection endpoint")
    # hostaddr is libpq's resolved connection address, unlike a URL host name.
    try:
        if not ipaddress.ip_address(info.hostaddr).is_loopback:
            raise SafetyError("PostgreSQL connection is not local")
    except ValueError as exc:
        raise SafetyError("Cannot verify PostgreSQL connection address") from exc
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT current_database(), current_user, session_user, "
            "shobj_description(d.oid, 'pg_database'), r.rolsuper, r.rolcreatedb, "
            "r.rolcreaterole, r.rolreplication, r.rolbypassrls, "
            "has_database_privilege(current_user, 'forge', 'CONNECT'), "
            "has_database_privilege(current_user, current_database(), 'CREATE'), "
            "has_schema_privilege(current_user, 'public', 'CREATE'), "
            "EXISTS (SELECT 1 FROM pg_auth_members WHERE member = r.oid) "
            "FROM pg_database d JOIN pg_roles r ON r.rolname = current_user "
            "WHERE d.datname = current_database()"
        )
        row = cursor.fetchone()
    if not row or row[:4] != ("forge_test", "forge_test_user", "forge_test_user", MARKER):
        raise SafetyError("PostgreSQL identity or test marker mismatch")
    if any(row[4:10]) or not all(row[10:12]) or row[12]:
        raise SafetyError("PostgreSQL role privileges are unsafe or insufficient")


def validate_redis_connection(client, host, port, db):
    """Verify configuration and selected DB on a dedicated Redis connection."""
    if not _local_host(host) or str(port) != "6379" or str(db) != "1":
        raise SafetyError("Unexpected Redis test endpoint or database")
    kwargs = client.connection_pool.connection_kwargs
    if not _local_host(str(kwargs.get("host", ""))) or str(kwargs.get("port")) != "6379":
        raise SafetyError("Unexpected Redis client endpoint")
    if str(kwargs.get("db")) != "1":
        raise SafetyError("Unexpected Redis client database")
    details = client.client_info()
    if str(details.get("db")) != "1":
        raise SafetyError("Redis connection selected an unexpected database")


_TEST_KEY = re.compile(
    r"(?:forge:scheduling:test:|forge:test:stream:|forge:test:events:)[0-9a-f]{32}"
)


def validate_cleanup_key(key, generated_key):
    if not isinstance(key, str) or key != generated_key or not _TEST_KEY.fullmatch(key):
        raise SafetyError("Unsafe Redis cleanup key")


def verify_infrastructure(config):
    """Read-only startup check; individual future connections still need checks."""
    import psycopg
    import redis

    try:
        with psycopg.connect(
            host=config["POSTGRES_HOST"],
            port=config["POSTGRES_PORT"],
            dbname=config["POSTGRES_DB"],
            user=config["POSTGRES_USER"],
            password=config["POSTGRES_PASSWORD"],
            connect_timeout=5,
        ) as conn:
            validate_postgres_connection(conn)
        with redis.Redis(
            host=config["REDIS_HOST"],
            port=int(config["REDIS_PORT"]),
            db=1,
            socket_connect_timeout=5,
            decode_responses=True,
        ) as client:
            validate_redis_connection(client, config["REDIS_HOST"], config["REDIS_PORT"], 1)
    except SafetyError:
        raise
    except (OSError, psycopg.Error, redis.RedisError) as exc:
        raise SafetyError("Isolated test infrastructure is unavailable or unverifiable") from exc
