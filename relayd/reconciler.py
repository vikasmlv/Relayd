"""Reconciler: heals the gap between Postgres (truth) and Redis (queue).

Covers:
  * API crashed after INSERT but before enqueue
  * Redis restarted / lost its last ~1s of writes (appendfsync everysec)
  * Redis was flushed entirely
For every non-terminal job older than a grace period it calls the
IDEMPOTENT enqueue script: if the job is already known to Redis nothing
happens; if it is missing it is re-added with its attempt count preserved.
"""
from __future__ import annotations

import logging
import signal
import threading

import redis
from prometheus_client import start_http_server

from . import metrics as m
from .config import Settings
from .db import init_schema, make_pool
from .logging_setup import setup_logging
from .queue import RelaydQueue
from .redis_client import make_redis

log = logging.getLogger("relayd.reconciler")

SCAN_SQL = (
    "SELECT id, type, priority, payload, max_retries, attempts FROM jobs "
    "WHERE status IN ('queued','running','retrying') "
    "AND updated_at < now() - make_interval(secs => %s) "
    "ORDER BY updated_at LIMIT %s"
)


def reconcile_once(pool, rq: RelaydQueue, grace_s: float, batch: int) -> int:
    with pool.connection() as conn:
        rows = conn.execute(SCAN_SQL, (grace_s, batch)).fetchall()
    if not rows:
        return 0
    flags = rq.enqueue_many([{
        "job_id": str(r["id"]), "priority": r["priority"], "max_retries": r["max_retries"],
        "payload": r["payload"], "attempts": r["attempts"], "job_type": r["type"],
    } for r in rows])
    fixed = [r["id"] for r, added in zip(rows, flags) if added]
    if fixed:
        with pool.connection() as conn:
            with conn.cursor() as cur:
                cur.executemany(
                    "UPDATE jobs SET status='queued', updated_at=now() WHERE id=%s", [(i,) for i in fixed])
                cur.executemany(
                    "INSERT INTO job_events (job_id, event, detail) VALUES (%s,'reconciled','missing from redis')",
                    [(i,) for i in fixed])
        m.RECONCILED.inc(len(fixed))
        log.warning("re-enqueued jobs missing from redis", extra={"count": len(fixed)})
    return len(fixed)


def main() -> None:
    s = Settings.from_env()
    setup_logging(s.log_level)
    rq = RelaydQueue(make_redis(s), s.key_prefix, s.visibility_timeout_ms)
    pool = make_pool(s, 1, 2)
    init_schema(pool)
    start_http_server(s.metrics_port)
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    log.info("reconciler started", extra={"interval_s": s.reconcile_interval_s, "grace_s": s.reconcile_grace_s})
    while not stop.wait(s.reconcile_interval_s):
        try:
            reconcile_once(pool, rq, s.reconcile_grace_s, s.reconcile_batch)
        except (redis.RedisError, Exception):  # noqa: BLE001 - keep the loop alive
            log.exception("reconcile pass failed")


if __name__ == "__main__":
    main()
