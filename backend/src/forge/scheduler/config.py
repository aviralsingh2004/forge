import math
import os
from dataclasses import dataclass


def validate_delivery_retry(max_retries: int, retry_delay_seconds: float) -> None:
    if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
        raise ValueError("delivery_max_retries must be a non-negative integer")
    if not math.isfinite(retry_delay_seconds) or retry_delay_seconds < 0:
        raise ValueError("delivery_retry_delay_seconds must be finite and non-negative")


@dataclass(frozen=True)
class SchedulerConfig:
    stream_name: str = "forge:events"
    consumer_group: str = "scheduler"
    consumer_name: str = "scheduler-1"
    pending_min_idle_ms: int = 60_000
    worker_heartbeat_timeout_seconds: int = 30
    delivery_timeout_seconds: float = 10.0
    delivery_max_retries: int = 3
    delivery_retry_delay_seconds: float = 1.0

    def __post_init__(self) -> None:
        validate_delivery_retry(self.delivery_max_retries, self.delivery_retry_delay_seconds)

    @classmethod
    def from_env(cls) -> "SchedulerConfig":
        return cls(
            stream_name=os.getenv("FORGE_REDIS_STREAM", cls.stream_name),
            consumer_group=os.getenv(
                "FORGE_SCHEDULER_CONSUMER_GROUP",
                cls.consumer_group,
            ),
            consumer_name=os.getenv(
                "FORGE_SCHEDULER_CONSUMER_NAME",
                cls.consumer_name,
            ),
            pending_min_idle_ms=int(
                os.getenv(
                    "FORGE_SCHEDULER_PENDING_MIN_IDLE_MS",
                    cls.pending_min_idle_ms,
                )
            ),
            worker_heartbeat_timeout_seconds=int(
                os.getenv(
                    "FORGE_SCHEDULER_WORKER_HEARTBEAT_TIMEOUT_SECONDS",
                    os.getenv(
                        "FORGE_WORKER_HEARTBEAT_TIMEOUT_SECONDS",
                        cls.worker_heartbeat_timeout_seconds,
                    ),
                )
            ),
            delivery_max_retries=int(
                os.getenv("FORGE_SCHEDULER_DELIVERY_MAX_RETRIES", cls.delivery_max_retries)
            ),
            delivery_retry_delay_seconds=float(
                os.getenv(
                    "FORGE_SCHEDULER_DELIVERY_RETRY_DELAY_SECONDS", cls.delivery_retry_delay_seconds
                )
            ),
            delivery_timeout_seconds=float(
                os.getenv(
                    "FORGE_SCHEDULER_DELIVERY_TIMEOUT_SECONDS",
                    cls.delivery_timeout_seconds,
                )
            ),
        )
