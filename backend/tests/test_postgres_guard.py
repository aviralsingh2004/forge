import asyncio
import runpy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

import forge_test_db
from forge_test_safety import SafetyError


def test_migration_uses_same_validated_connection(monkeypatch):
    connection = object()
    validated = []
    passed = []
    monkeypatch.setattr(forge_test_db, "validate_sqlalchemy_connection", validated.append)
    monkeypatch.setattr(
        forge_test_db.command, "upgrade", lambda cfg, rev: passed.append((cfg, rev))
    )
    forge_test_db.migrate_on_connection(connection, "upgrade")
    assert validated == [connection]
    assert passed[0][0].attributes["connection"] is connection
    assert passed[0][1] == "head"


@pytest.mark.parametrize("direction", ["upgrade", "downgrade"])
def test_unsafe_target_blocks_migration(monkeypatch, direction):
    def reject(_connection):
        raise SafetyError("unsafe")

    monkeypatch.setattr(forge_test_db, "validate_sqlalchemy_connection", reject)
    operation = MagicMock()
    monkeypatch.setattr(forge_test_db.command, direction, operation)
    with pytest.raises(SafetyError):
        forge_test_db.migrate_on_connection(object(), direction)
    operation.assert_not_called()


def test_migration_errors_propagate(monkeypatch):
    monkeypatch.setattr(forge_test_db, "validate_sqlalchemy_connection", lambda _: None)
    monkeypatch.setattr(forge_test_db.command, "upgrade", MagicMock(side_effect=RuntimeError("x")))
    with pytest.raises(RuntimeError):
        forge_test_db.migrate_on_connection(object(), "upgrade")


def test_checkout_validates_independent_connections(monkeypatch):
    verified = []
    monkeypatch.setattr(forge_test_db, "validate_postgres_connection", verified.append)
    first, second = MagicMock(), MagicMock()
    forge_test_db.validate_checkout(first, None, None)
    forge_test_db.validate_checkout(second, None, None)
    assert [obj.connection for obj in verified] == [first, second]


def test_unsafe_checkout_stops_before_cleanup(monkeypatch):
    cleanup = MagicMock()
    monkeypatch.setattr(
        forge_test_db, "validate_postgres_connection", MagicMock(side_effect=SafetyError("unsafe"))
    )
    with pytest.raises(SafetyError):
        forge_test_db.validate_checkout(MagicMock(), None, None)
        cleanup()
    cleanup.assert_not_called()


@pytest.mark.parametrize("external", [True, False])
def test_alembic_env_connection_selection(monkeypatch, external):
    from alembic import context

    import forge.db.config

    supplied = object()
    config = MagicMock()
    config.config_file_name = None
    config.attributes = {"connection": supplied} if external else {}
    monkeypatch.setattr(context, "config", config, raising=False)
    monkeypatch.setattr(context, "is_offline_mode", lambda: False, raising=False)
    configure = MagicMock()
    monkeypatch.setattr(context, "configure", configure, raising=False)
    monkeypatch.setattr(context, "begin_transaction", MagicMock(), raising=False)
    monkeypatch.setattr(context, "run_migrations", MagicMock(), raising=False)
    monkeypatch.setattr(
        forge.db.config, "get_settings", lambda: SimpleNamespace(async_database_url="unused")
    )
    ran_default = []

    def fake_run(coro):
        ran_default.append(True)
        coro.close()

    monkeypatch.setattr(asyncio, "run", fake_run)
    with patch("sqlalchemy.ext.asyncio.async_engine_from_config") as create_engine:
        runpy.run_path(str(Path(__file__).resolve().parents[2] / "alembic/env.py"))
    create_engine.assert_not_called()
    if external:
        assert configure.call_args.kwargs["connection"] is supplied
        assert not ran_default
    else:
        configure.assert_not_called()
        assert ran_default


def test_failed_fixture_setup_does_not_downgrade(monkeypatch):
    import conftest
    import forge.db.config

    options = MagicMock()
    options.getoption.return_value = "integration"
    monkeypatch.setattr(
        forge.db.config,
        "get_settings",
        lambda: SimpleNamespace(async_database_url="unused"),
    )
    migrate = MagicMock(side_effect=SafetyError("unsafe"))
    monkeypatch.setattr(forge_test_db, "run_migration", migrate)
    fixture = conftest.migrated_database.__wrapped__(options)
    with pytest.raises(SafetyError):
        next(fixture)
    assert migrate.call_args_list == [(("unused", "upgrade"),)]


def test_fixture_migrates_up_and_down(monkeypatch):
    import conftest
    import forge.db.config

    options = MagicMock()
    options.getoption.return_value = "integration"
    monkeypatch.setattr(
        forge.db.config,
        "get_settings",
        lambda: SimpleNamespace(async_database_url="test-url"),
    )
    migrate = MagicMock()
    monkeypatch.setattr(forge_test_db, "run_migration", migrate)
    fixture = conftest.migrated_database.__wrapped__(options)
    assert next(fixture) == "test-url"
    with pytest.raises(StopIteration):
        next(fixture)
    assert [call.args for call in migrate.call_args_list] == [
        ("test-url", "upgrade"),
        ("test-url", "downgrade"),
    ]
