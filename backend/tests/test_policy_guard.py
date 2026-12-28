import os
import socket
import subprocess
import sys

import pytest

from forge_test_policy import IntegrationLock, PolicyError, classify


def test_classification_mixed_module_and_overlaps():
    assert classify(
        "test_scheduler_runner.py", "test_run_once_processes_pending_messages_before_new", []
    ) == {"unit"}
    assert classify(
        "test_scheduler_runner.py",
        "test_cross_consumer_stale_message_recovery_integration",
        ["migrated_database", "real_redis"],
    ) == {"integration", "postgres", "redis"}
    assert classify(
        "test_execution_integration.py",
        "test_scheduler_assignment_to_real_docker_execution_db",
        ["migrated_database"],
    ) == {"integration", "postgres", "docker"}


def test_unknown_and_contradictory_classifications():
    with pytest.raises(PolicyError):
        classify("test_unknown.py", "test_unknown", [])
    with pytest.raises(PolicyError):
        classify(
            "test_scheduler.py",
            "test_get_next_job_returns_none_when_no_jobs_exist",
            ["migrated_database"],
            {"unit"},
        )


def _child(path, code):
    env = os.environ.copy()
    env["PYTHONPATH"] = os.path.dirname(__file__)
    return subprocess.Popen(
        [sys.executable, "-u", "-c", code, str(path)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def test_lock_excludes_other_process_and_releases(tmp_path):
    path = tmp_path / "suite.lock"
    first = IntegrationLock(path)
    first.acquire()
    code = (
        "import sys; from forge_test_policy import IntegrationLock; "
        "x=IntegrationLock(sys.argv[1]); x.acquire(); x.release()"
    )
    second = _child(path, code)
    second.communicate(timeout=10)
    assert second.returncode != 0
    first.release()
    third = _child(path, code)
    third.communicate(timeout=10)
    assert third.returncode == 0


def test_lock_released_on_process_termination(tmp_path):
    path = tmp_path / "suite.lock"
    code = (
        "import sys,time; from forge_test_policy import IntegrationLock; "
        "x=IntegrationLock(sys.argv[1]); x.acquire(); print('ready',flush=True); time.sleep(30)"
    )
    child = _child(path, code)
    try:
        assert child.stdout.readline().strip() == "ready"
        with pytest.raises(PolicyError):
            IntegrationLock(path).acquire()
    finally:
        child.terminate()
        child.communicate(timeout=10)
    lock = IntegrationLock(path)
    lock.acquire()
    lock.release()


def test_unit_mode_blocks_network(pytestconfig):
    if pytestconfig.getoption("--forge-mode") == "integration":
        from conftest import _deny_connect

        with pytest.raises(RuntimeError, match="disabled in unit mode"):
            _deny_connect()
        return
    sock = socket.socket()
    try:
        with pytest.raises(RuntimeError, match="disabled in unit mode"):
            sock.connect(("127.0.0.1", 1))
    finally:
        sock.close()


def test_unknown_function_rejected():
    with pytest.raises(PolicyError):
        classify("test_scheduler.py", "test_not_reviewed", [])


def test_setup_failure_releases_lock(monkeypatch, tmp_path):
    from unittest.mock import MagicMock

    import conftest
    from forge_test_safety import SafetyError

    path = tmp_path / "fixture.lock"
    config = MagicMock()
    config.args = []
    config.getoption.side_effect = lambda name, **kw: {
        "--forge-inventory": False,
        "--forge-mode": "integration",
        "numprocesses": None,
    }.get(name)
    monkeypatch.setattr(conftest, "IntegrationLock", lambda: IntegrationLock(path))
    monkeypatch.setattr(
        conftest, "load_test_config", lambda _: (_ for _ in ()).throw(SafetyError("unsafe"))
    )
    with pytest.raises(pytest.UsageError):
        conftest.pytest_configure(config)
    lock = IntegrationLock(path)
    lock.acquire()
    lock.release()


def test_parallel_integration_rejected(monkeypatch):
    from unittest.mock import MagicMock

    import conftest

    config = MagicMock()
    config.args = []
    config.getoption.side_effect = lambda name, **kw: {
        "--forge-inventory": False,
        "--forge-mode": "integration",
        "numprocesses": 2,
    }.get(name)
    monkeypatch.delenv("PYTEST_XDIST_WORKER", raising=False)
    with pytest.raises(pytest.UsageError, match="Parallel"):
        conftest.pytest_configure(config)


def test_lock_held_until_unconfigure(tmp_path):
    from types import SimpleNamespace

    import conftest

    path = tmp_path / "teardown.lock"
    lock = IntegrationLock(path)
    lock.acquire()
    config = SimpleNamespace(_forge_lock=lock)
    with pytest.raises(PolicyError):
        IntegrationLock(path).acquire()
    conftest.pytest_unconfigure(config)
    next_lock = IntegrationLock(path)
    next_lock.acquire()
    next_lock.release()


def test_unit_mode_does_not_acquire_lock(monkeypatch):
    from unittest.mock import MagicMock

    import conftest

    config = MagicMock()
    config.args = []
    config.getoption.side_effect = lambda name, **kw: {
        "--forge-inventory": False,
        "--forge-mode": "unit",
    }.get(name)
    attempted = MagicMock(side_effect=AssertionError("lock must not be used"))
    monkeypatch.setattr(conftest, "IntegrationLock", attempted)
    monkeypatch.setattr(conftest.os, "environ", dict(conftest.os.environ))
    original_connect = socket.socket.connect
    original_connect_ex = socket.socket.connect_ex
    try:
        conftest.pytest_configure(config)
        attempted.assert_not_called()
    finally:
        socket.socket.connect = original_connect
        socket.socket.connect_ex = original_connect_ex
