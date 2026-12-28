from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest

from forge_test_safety import (
    MARKER,
    SafetyError,
    load_test_config,
    validate_cleanup_key,
    validate_postgres_connection,
    validate_redis_connection,
)


def config_text(**overrides):
    values = {
        "POSTGRES_HOST": "localhost",
        "POSTGRES_PORT": "5432",
        "POSTGRES_DB": "forge_test",
        "POSTGRES_USER": "forge_test_user",
        "POSTGRES_PASSWORD": "local-test",
        "REDIS_HOST": "localhost",
        "REDIS_PORT": "6379",
        "REDIS_DB": "1",
    }
    values.update(overrides)
    return "".join(f"{key}={value}\n" for key, value in values.items())


def test_missing_config(tmp_path):
    with pytest.raises(SafetyError):
        load_test_config(tmp_path / "missing")


@pytest.mark.parametrize(
    "text",
    [
        "POSTGRES_DB=forge_test\n",
        config_text(POSTGRES_DB="forge"),
        config_text(POSTGRES_DB="other"),
        config_text(POSTGRES_USER="forge"),
        config_text(POSTGRES_HOST="example.org"),
        config_text(REDIS_DB="0"),
        config_text(REDIS_DB="2"),
    ],
)
def test_invalid_config(tmp_path, text):
    path = tmp_path / "test.env"
    path.write_text(text)
    with pytest.raises(SafetyError):
        load_test_config(path)


def test_valid_config(tmp_path):
    path = tmp_path / "test.env"
    path.write_text(config_text())
    assert load_test_config(path)["POSTGRES_DB"] == "forge_test"


def postgres(row=None, **info):
    connection = MagicMock()
    connection.info = SimpleNamespace(
        **(
            {
                "dbname": "forge_test",
                "user": "forge_test_user",
                "host": "localhost",
                "hostaddr": "127.0.0.1",
                "port": 5432,
            }
            | info
        )
    )
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = row or (
        "forge_test",
        "forge_test_user",
        "forge_test_user",
        MARKER,
        False,
        False,
        False,
        False,
        False,
        False,
        True,
        True,
        False,
    )
    return connection


def test_valid_postgres():
    validate_postgres_connection(postgres())


@pytest.mark.parametrize(
    "changes",
    [
        {"dbname": "forge"},
        {"user": "forge"},
        {"host": "example.org"},
        {"hostaddr": "192.0.2.1"},
        {"port": 5433},
    ],
)
def test_bad_connection_rejected_before_query(changes):
    conn = postgres(**changes)
    with pytest.raises(SafetyError):
        validate_postgres_connection(conn)
    conn.cursor.assert_not_called()


@pytest.mark.parametrize(
    "index,value",
    [
        (0, "forge"),
        (1, "forge"),
        (2, "forge"),
        (3, None),
        (3, "wrong"),
        (4, True),
        (5, True),
        (6, True),
        (7, True),
        (8, True),
        (9, True),
        (10, False),
        (11, False),
        (12, True),
    ],
)
def test_unsafe_postgres_identity(index, value):
    row = list(postgres().cursor.return_value.__enter__.return_value.fetchone.return_value)
    row[index] = value
    conn = postgres(tuple(row))
    with pytest.raises(SafetyError):
        validate_postgres_connection(conn)
    assert conn.cursor.return_value.__enter__.return_value.execute.call_count == 1


@pytest.mark.parametrize(
    "db,actual,valid", [(0, 0, False), (1, 1, True), (2, 2, False), (1, 0, False)]
)
def test_redis_database(db, actual, valid):
    client = Mock()
    client.connection_pool.connection_kwargs = {"host": "localhost", "port": 6379, "db": db}
    client.client_info.return_value = {"db": actual}
    if valid:
        validate_redis_connection(client, "localhost", 6379, db)
    else:
        with pytest.raises(SafetyError):
            validate_redis_connection(client, "localhost", 6379, db)
    client.delete.assert_not_called()


def test_cleanup_key():
    key = "forge:test:stream:" + "a" * 32
    validate_cleanup_key(key, key)
    for unsafe in ("forge:scheduling", "forge:test:stream:bad", "forge:test:events:" + "b" * 32):
        with pytest.raises(SafetyError):
            validate_cleanup_key(unsafe, key)
