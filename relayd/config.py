"""All configuration comes from environment variables (12-factor)."""
from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _bool(name: str, default: bool) -> bool:
    return os.environ.get(name, str(default)).lower() in ("1", "true", "yes")


@dataclass(frozen=True)
class Settings:
    redis_url: str
    database_url: str
    key_prefix: str
    # visibility timeout / heartbeat
    visibility_timeout_ms: int
    heartbeat_interval_ms: int
    max_job_runtime_s: float
    # retries
    backoff_base_ms: int
    backoff_cap_ms: int
    # worker
    worker_concurrency: int
    dequeue_batch: int
    prefetch: int
    poll_interval_ms: int
    maintenance_interval_ms: int
    writer_flush_ms: int
    writer_batch_max: int
    metrics_port: int
    allow_crash_handler: bool
    # reconciler
    reconcile_interval_s: float
    reconcile_grace_s: float
    reconcile_batch: int
    # api
    api_pool_size: int
    log_level: str

    @classmethod
    def from_env(cls) -> "Settings":
        s = cls(
            redis_url=os.environ.get("REDIS_URL", "redis://localhost:6379/0"),
            database_url=os.environ.get(
                "DATABASE_URL", "postgresql://relayd:relayd@localhost:5432/relayd"
            ),
            key_prefix=os.environ.get("KEY_PREFIX", "relayd"),
            visibility_timeout_ms=_int("VISIBILITY_TIMEOUT_MS", 30_000),
            heartbeat_interval_ms=_int("HEARTBEAT_INTERVAL_MS", 10_000),
            max_job_runtime_s=_float("MAX_JOB_RUNTIME_S", 300),
            backoff_base_ms=_int("BACKOFF_BASE_MS", 1_000),
            backoff_cap_ms=_int("BACKOFF_CAP_MS", 60_000),
            worker_concurrency=_int("WORKER_CONCURRENCY", 8),
            dequeue_batch=_int("DEQUEUE_BATCH", 5),
            prefetch=_int("PREFETCH", 16),
            poll_interval_ms=_int("POLL_INTERVAL_MS", 50),
            maintenance_interval_ms=_int("MAINTENANCE_INTERVAL_MS", 1_000),
            writer_flush_ms=_int("WRITER_FLUSH_MS", 50),
            writer_batch_max=_int("WRITER_BATCH_MAX", 500),
            metrics_port=_int("METRICS_PORT", 9100),
            allow_crash_handler=_bool("ALLOW_CRASH_HANDLER", False),
            reconcile_interval_s=_float("RECONCILE_INTERVAL_S", 10),
            reconcile_grace_s=_float("RECONCILE_GRACE_S", 30),
            reconcile_batch=_int("RECONCILE_BATCH", 1000),
            api_pool_size=_int("API_POOL_SIZE", 10),
            log_level=os.environ.get("LOG_LEVEL", "INFO"),
        )
        # Heartbeat must be comfortably shorter than the visibility timeout,
        # otherwise a healthy worker's job can be reaped between two beats.
        if s.heartbeat_interval_ms * 2 > s.visibility_timeout_ms:
            raise ValueError(
                "HEARTBEAT_INTERVAL_MS must be <= VISIBILITY_TIMEOUT_MS / 2"
            )
        return s
