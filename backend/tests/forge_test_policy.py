"""Classification and single-host integration-run protection."""

import fcntl
import os
import stat
from pathlib import Path

from forge_test_inventory import TESTS


class PolicyError(RuntimeError):
    pass


LOCK_PATH = Path("/tmp/forge-integration-suite.lock")


class IntegrationLock:
    def __init__(self, path=LOCK_PATH):
        self.path = Path(path)
        self.fd = None

    def acquire(self):
        flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(self.path, flags, 0o600)
            info = os.fstat(fd)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or info.st_nlink != 1
                or info.st_mode & 0o077
            ):
                raise PolicyError("Integration lock file is unsafe")
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if "fd" in locals():
                os.close(fd)
            raise PolicyError("Integration lock unavailable or another suite is running") from exc
        except Exception:
            os.close(fd)
            raise
        self.fd = fd

    def release(self):
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None


SAFE_TESTS = {
    "test_test_safety.py",
    "test_postgres_guard.py",
    "test_redis_guard.py",
    "test_policy_guard.py",
}
AUDITED_MODULES = {
    "test_attempts_integration.py",
    "test_attempt_numbering.py",
    "test_execution_integration.py",
    "test_executor_base.py",
    "test_executor_docker.py",
    "test_health.py",
    "test_jobs_integration.py",
    "test_models.py",
    "test_outbox_integration.py",
    "test_postgres_integration.py",
    "test_redis_streams_integration.py",
    "test_reservation_release_integration.py",
    "test_scheduler.py",
    "test_scheduler_concurrency.py",
    "test_scheduler_consumer.py",
    "test_scheduler_delivery.py",
    "test_scheduler_delivery_integration.py",
    "test_scheduler_processor.py",
    "test_scheduler_runner.py",
    "test_scheduler_runtime.py",
    "test_scheduler_retry.py",
    "test_smoke.py",
    "test_worker.py",
    "test_worker_assignment.py",
    "test_worker_assignment_details.py",
    "test_worker_assignment_execution.py",
    "test_worker_delivery.py",
    "test_worker_execution.py",
    "test_worker_heartbeat.py",
    "test_worker_main.py",
    "test_worker_reaper.py",
    "test_worker_recovery_concurrency.py",
    "test_worker_registration.py",
    "test_worker_request_builder.py",
    "test_worker_runtime.py",
    "test_workers_integration.py",
} | SAFE_TESTS


def classify(module, name, fixtures, existing=()):
    if module not in AUDITED_MODULES:
        raise PolicyError("Unclassified test module: " + module)
    if name not in TESTS.get(module, ()):
        raise PolicyError("Unclassified test function: " + module + "::" + name)
    marks = set()
    if "migrated_database" in fixtures:
        marks.add("postgres")
    if set(fixtures) & {
        "redis_streams",
        "real_redis",
        "real_redis_client",
        "redis_stream_and_group",
    }:
        marks.add("redis")
    if (
        module == "test_outbox_integration.py"
        and name == "test_add_outbox_event_does_not_publish_to_redis"
    ):
        marks.add("redis")
    if (
        module == "test_execution_integration.py"
        and name == "test_scheduler_assignment_to_real_docker_execution_db"
    ):
        marks.add("docker")
    marks.add("integration" if marks else "unit")
    existing = set(existing) & {"unit", "integration", "postgres", "redis", "docker"}
    if existing and existing != marks:
        raise PolicyError("Contradictory test classification")
    return marks
