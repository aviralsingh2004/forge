"""Early, fail-closed pytest modes for Forge."""

import os
import socket
from pathlib import Path

import pytest

from forge_test_policy import AUDITED_MODULES, IntegrationLock, PolicyError, classify
from forge_test_safety import REQUIRED, SafetyError, load_test_config, verify_infrastructure

_NAMES = ("unit", "integration", "postgres", "redis", "docker")
_PLACEHOLDERS = {
    "POSTGRES_HOST": "127.0.0.1",
    "POSTGRES_PORT": "1",
    "POSTGRES_DB": "forge_unit_forbidden",
    "POSTGRES_USER": "forge_unit_forbidden",
    "POSTGRES_PASSWORD": "not-a-credential",
    "REDIS_HOST": "127.0.0.1",
    "REDIS_PORT": "1",
    "REDIS_DB": "15",
    "REDIS_STREAM_NAME": "forge:unit:forbidden",
    "REDIS_CONSUMER_GROUP": "forge-unit",
}


def pytest_addoption(parser):
    parser.addoption("--forge-mode", choices=("unit", "integration"), default="unit")
    parser.addoption("--forge-inventory", action="store_true", help="Collect original tests only")
    parser.addoption(
        "--forge-docker", action="store_true", help="Explicitly enable Docker integration"
    )


def _deny_connect(*args, **kwargs):
    raise RuntimeError("Network connections are disabled in unit mode")


def pytest_configure(config):
    if config.getoption("--forge-inventory") and not config.getoption("collectonly"):
        raise pytest.UsageError("--forge-inventory requires --collect-only")
    if config.getoption("--forge-mode") == "unit":
        for key, value in _PLACEHOLDERS.items():
            os.environ[key] = value
        config._forge_socket_connect = socket.socket.connect
        config._forge_socket_connect_ex = socket.socket.connect_ex
        socket.socket.connect = _deny_connect
        socket.socket.connect_ex = _deny_connect
        return
    if os.environ.get("PYTEST_XDIST_WORKER") or config.getoption(
        "numprocesses", default=None
    ) not in (None, 0, "0"):
        raise pytest.UsageError("Parallel integration execution is not supported")
    lock = IntegrationLock()
    try:
        lock.acquire()
        config._forge_lock = lock
        values = load_test_config(Path(__file__).resolve().parents[2] / ".env.test")
        for key in REQUIRED:
            os.environ[key] = values[key]
        for key in ("REDIS_STREAM_NAME", "REDIS_CONSUMER_GROUP"):
            os.environ[key] = values.get(key, "forge:test:disabled")
        verify_infrastructure(values)
        from forge_test_db import install_checkout_guard

        install_checkout_guard()
    except (SafetyError, PolicyError) as exc:
        lock.release()
        raise pytest.UsageError(str(exc)) from None
    except BaseException:
        lock.release()
        raise


def pytest_unconfigure(config):
    lock = getattr(config, "_forge_lock", None)
    if lock is not None:
        lock.release()
    if hasattr(config, "_forge_socket_connect"):
        socket.socket.connect = config._forge_socket_connect
        socket.socket.connect_ex = config._forge_socket_connect_ex


def pytest_ignore_collect(collection_path, config):
    path = Path(str(collection_path))
    if path.is_file() and path.suffix == ".py" and path.name.startswith("test_"):
        if path.name not in AUDITED_MODULES:
            raise pytest.UsageError("Unclassified test module: " + path.name)
        return None
    return None


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config, items):
    deselected = []
    for item in items:
        module = Path(str(item.path)).name
        existing = {mark.name for mark in item.iter_markers() if mark.name in _NAMES}
        try:
            categories = classify(
                module, item.originalname or item.name.split("[", 1)[0], item.fixturenames, existing
            )
        except PolicyError as exc:
            raise pytest.UsageError(str(exc)) from None
        for name in categories:
            if name not in existing:
                item.add_marker(getattr(pytest.mark, name))
        if (
            config.getoption("--forge-mode") == "unit"
            and not config.getoption("--forge-inventory")
            and "integration" in categories
        ):
            deselected.append(item)
    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = [item for item in items if item not in deselected]


def pytest_collection_finish(session):
    config = session.config
    if config.getoption("--forge-inventory"):
        return
    if any(item.get_closest_marker("docker") for item in session.items):
        if config.getoption("--forge-mode") != "integration" or not config.getoption(
            "--forge-docker"
        ):
            raise pytest.UsageError("Docker tests require integration mode and --forge-docker")


@pytest.fixture(scope="module")
def migrated_database(pytestconfig):
    if pytestconfig.getoption("--forge-mode") != "integration":
        raise pytest.UsageError("Database fixtures require integration mode")
    from forge.db.config import get_settings
    from forge_test_db import run_migration

    url = get_settings().async_database_url
    run_migration(url, "upgrade")
    try:
        yield url
    finally:
        run_migration(url, "downgrade")
