"""Relayd worker process.

Threads inside one worker:
  fetcher      - pulls batches from Redis (Lua dequeue) into a bounded local buffer
  executors xN - run handlers
  heartbeat    - extends the visibility deadline of every leased job
  maintenance  - reaper (expired leases -> ready/DLQ) + promoter (delayed -> ready)
  state writer - batches Postgres updates, THEN acks/nacks in Redis

Ordering rule that gives at-least-once:  Postgres commit  ->  Redis ack.
If we die between the two, the job is still inflight in Redis, the lease
expires, and the job is delivered again (duplicate, never lost).
"""
from __future__ import annotations

import logging
import os
import queue as pyqueue
import signal
import socket
import threading
import time
from dataclasses import dataclass
from typing import Callable

import redis
from prometheus_client import start_http_server
from psycopg.types.json import Jsonb

from . import metrics as m
from .backoff import compute_backoff_ms
from .config import Settings
from .db import init_schema, make_pool
from .handlers import HANDLERS
from .logging_setup import setup_logging
from .queue import Job, RelaydQueue
from .redis_client import make_redis

log = logging.getLogger("relayd.worker")

UPDATE_SQL = (
    "UPDATE jobs SET status=%s, attempts=%s, last_error=COALESCE(%s, last_error), updated_at=now() "
    "WHERE id=%s AND attempts <= %s"          # attempt guard: late/stale writers can't go backwards
)
RESULT_SQL = (
    "INSERT INTO job_results (job_id, result, created_at) VALUES (%s, %s, clock_timestamp()) "
    "ON CONFLICT (job_id) DO NOTHING"
)
# clock_timestamp() = real wall time of the insert (now() would be the txn start),
# which keeps the benchmark's measured window honest.
EVENT_SQL = (
    "INSERT INTO job_events (job_id, event, attempt, detail, created_at) "
    "VALUES (%s,%s,%s,%s, clock_timestamp())"
)


@dataclass
class Op:
    job_id: str
    status: str                  # running | succeeded | retrying | dead | queued
    attempt: int
    event: str                   # started | succeeded | retry | dead | visibility_timeout
    detail: str | None = None
    error: str | None = None
    result: dict | None = None
    finalize: str | None = None  # 'ack' | 'nack' | None
    token: str | None = None
    delay_ms: int = 0


@dataclass
class ActiveJob:
    token: str
    started: float
    lost: bool = False


class StateWriter(threading.Thread):
    def __init__(self, pool, rq: RelaydQueue, settings: Settings, release: Callable[[list[str]], None]):
        super().__init__(name="state-writer", daemon=True)
        self.pool, self.rq, self.s, self._release = pool, rq, settings, release
        self._q: pyqueue.Queue[Op] = pyqueue.Queue()
        self._stop_evt = threading.Event()

    def submit(self, op: Op) -> None:
        self._q.put(op)

    def stop(self) -> None:
        self._stop_evt.set()

    def run(self) -> None:
        flush_s = self.s.writer_flush_ms / 1000.0
        while not (self._stop_evt.is_set() and self._q.empty()):
            try:
                batch = [self._q.get(timeout=flush_s)]
            except pyqueue.Empty:
                continue
            while len(batch) < self.s.writer_batch_max:
                try:
                    batch.append(self._q.get_nowait())
                except pyqueue.Empty:
                    break
            self._flush(batch)

    def _flush(self, batch: list[Op]) -> None:
        m.WRITER_BATCH.observe(len(batch))
        finalizing = [op for op in batch if op.finalize]
        # 1) durable state first
        try:
            with self.pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.executemany(UPDATE_SQL, [
                        (o.status, o.attempt, o.error, o.job_id, o.attempt) for o in batch])
                    results = [(o.job_id, Jsonb(o.result)) for o in batch if o.result is not None]
                    if results:
                        cur.executemany(RESULT_SQL, results)
                    cur.executemany(EVENT_SQL, [
                        (o.job_id, o.event, o.attempt, o.detail) for o in batch])
        except Exception:
            m.WRITER_ERRORS.labels("postgres").inc()
            log.exception("postgres flush failed; leases will expire and jobs be redelivered",
                          extra={"ops": len(batch)})
            self._release([o.job_id for o in finalizing])   # stop heartbeating => reaper recovers them
            return
        # 2) only now tell Redis the job is done / failed
        if not finalizing:
            return
        acks = [(o.job_id, o.token) for o in finalizing if o.finalize == "ack"]
        nacks = [(o.job_id, o.token, o.delay_ms) for o in finalizing if o.finalize == "nack"]
        try:
            ack_res, nack_res = self.rq.finalize(acks, nacks)
            stale = sum(1 for r in ack_res if not r) + sum(1 for r in nack_res if r == "stale")
            if stale:
                m.LEASE_LOST.inc(stale)
                log.warning("finalize rejected (stale lease): job was redelivered elsewhere",
                            extra={"count": stale})
        except redis.RedisError:
            m.WRITER_ERRORS.labels("redis").inc()
            log.exception("redis finalize failed; jobs will be redelivered after visibility timeout")
        finally:
            self._release([o.job_id for o in finalizing])


class Worker:
    def __init__(self, settings: Settings, rq: RelaydQueue, pool, worker_id: str | None = None,
                 handlers: dict | None = None):
        self.s = settings
        self.rq = rq
        self.pool = pool
        self.worker_id = worker_id or f"{socket.gethostname()}-{os.getpid()}"
        self.handlers = handlers or HANDLERS
        self._local: pyqueue.Queue[Job] = pyqueue.Queue(maxsize=settings.prefetch)
        self._active: dict[str, ActiveJob] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()          # stop fetching
        self._fetch_done = threading.Event()
        self._bg_stop = threading.Event()       # stop heartbeat/maintenance
        self._threads: list[threading.Thread] = []
        self.writer = StateWriter(pool, rq, settings, self._release)

    # ----------------------------------------------------------- lifecycle
    def start(self) -> None:
        self.writer.start()
        self._spawn("fetcher", self._fetch_loop)
        for i in range(self.s.worker_concurrency):
            self._spawn(f"exec-{i}", self._exec_loop)
        self._spawn("heartbeat", self._heartbeat_loop)
        self._spawn("maintenance", self._maintenance_loop)
        log.info("worker started", extra={"worker_id": self.worker_id,
                                          "concurrency": self.s.worker_concurrency})

    def _spawn(self, name: str, fn) -> None:
        t = threading.Thread(target=fn, name=name, daemon=True)
        t.start()
        self._threads.append(t)

    def stop(self, timeout: float = 30) -> None:
        """Graceful: stop fetching, finish leased jobs, flush state."""
        self._stop.set()
        deadline = time.monotonic() + timeout
        for t in self._threads:
            if t.name == "fetcher":
                t.join(max(0, deadline - time.monotonic()))
        self._fetch_done.set()
        for t in self._threads:
            if t.name.startswith("exec-"):
                t.join(max(0, deadline - time.monotonic()))
        self.writer.stop()
        self.writer.join(max(0, deadline - time.monotonic()))
        self._bg_stop.set()
        for t in self._threads:
            if t.name in ("heartbeat", "maintenance"):
                t.join(2)
        log.info("worker stopped", extra={"worker_id": self.worker_id})

    def _release(self, job_ids: list[str]) -> None:
        with self._lock:
            for j in job_ids:
                self._active.pop(j, None)
            m.ACTIVE_JOBS.set(len(self._active))

    # --------------------------------------------------------------- loops
    def _fetch_loop(self) -> None:
        poll = self.s.poll_interval_ms / 1000.0
        while not self._stop.is_set():
            free = self.s.prefetch - self._local.qsize()
            if free <= 0:
                self._stop.wait(0.005)
                continue
            try:
                jobs = self.rq.dequeue(self.worker_id, min(free, self.s.dequeue_batch))
            except redis.RedisError:
                log.exception("dequeue failed; backing off")
                self._stop.wait(1.0)
                continue
            if not jobs:
                self._stop.wait(poll)
                continue
            now = time.monotonic()
            with self._lock:
                for j in jobs:
                    self._active[j.id] = ActiveJob(j.token, now)
                m.ACTIVE_JOBS.set(len(self._active))
            for j in jobs:
                self._local.put(j)

    def _exec_loop(self) -> None:
        while True:
            try:
                job = self._local.get(timeout=0.2)
            except pyqueue.Empty:
                if self._fetch_done.is_set():
                    return
                continue
            self._run_job(job)

    def _run_job(self, job: Job) -> None:
        log.info("job started", extra={
        "job_id": job.id,
        "worker_id": self.worker_id,
        "attempt": job.attempts
        })
        self.writer.submit(Op(job.id, "running", job.attempts, "started"))
        handler = self.handlers.get(job.type)
        t0 = time.monotonic()
        try:
            if handler is None:
                raise LookupError(f"unknown job type {job.type!r}")
            result = handler(job)
        except Exception as exc:  # noqa: BLE001 - handler failures are data, not crashes
            m.PROCESSING_SECONDS.labels(job.type).observe(time.monotonic() - t0)
            exhausted = job.attempts > job.max_retries
            delay = compute_backoff_ms(job.attempts, self.s.backoff_base_ms, self.s.backoff_cap_ms)
            m.JOBS_PROCESSED.labels(job.type, "dead" if exhausted else "retry").inc()
            if not exhausted:
                m.JOB_RETRIES.labels(job.type).inc()
            log.warning("job failed", extra={
                "job_id": job.id, "attempt": job.attempts, "max_retries": job.max_retries,
                "outcome": "dead" if exhausted else "retry", "retry_in_ms": None if exhausted else delay,
                "error": repr(exc)})
            self.writer.submit(Op(
                job.id, "dead" if exhausted else "retrying", job.attempts,
                "dead" if exhausted else "retry",
                detail=None if exhausted else f"retry_in_ms={delay}",
                error=repr(exc)[:2000], finalize="nack", token=job.token, delay_ms=delay))
            return
        m.PROCESSING_SECONDS.labels(job.type).observe(time.monotonic() - t0)
        with self._lock:
            active = self._active.get(job.id)
            lease_lost = active is None or active.token != job.token or active.lost

        if lease_lost:
            log.warning("discarding result: lease lost", extra={"job_id": job.id})
            return

        m.JOBS_PROCESSED.labels(job.type, "succeeded").inc()
        self.writer.submit(Op(
            job.id, "succeeded", job.attempts, "succeeded",
            result=result if isinstance(result, dict) else {"value": result},
            finalize="ack", token=job.token))

    def _heartbeat_loop(self) -> None:
        interval = self.s.heartbeat_interval_ms / 1000.0
        while not self._bg_stop.wait(interval):
            now = time.monotonic()
            with self._lock:
                items = [(jid, a.token) for jid, a in self._active.items()
                         if not a.lost and now - a.started <= self.s.max_job_runtime_s]
                capped = [jid for jid, a in self._active.items()
                          if now - a.started > self.s.max_job_runtime_s and not a.lost]
            for jid in capped:   # runaway handler: stop extending => reaper reclaims it
                log.error("job exceeded MAX_JOB_RUNTIME_S; no longer heartbeating", extra={"job_id": jid})
                with self._lock:
                    if jid in self._active:
                        self._active[jid].lost = True
            if not items:
                continue
            try:
                oks = self.rq.heartbeat(items)
            except redis.RedisError:
                m.HEARTBEAT_ERRORS.inc()
                log.exception("heartbeat failed")
                continue
            for (jid, _), ok in zip(items, oks):
                if not ok:
                    m.LEASE_LOST.inc()
                    log.warning("lease lost (job was reaped); result will be discarded by fencing",
                                extra={"job_id": jid})
                    with self._lock:
                        if jid in self._active:
                            self._active[jid].lost = True

    def _maintenance_loop(self) -> None:
        interval = self.s.maintenance_interval_ms / 1000.0
        while not self._bg_stop.wait(interval):
            try:
                while True:   # drain backlog of expired leases
                    reaped = self.rq.reap(500)
                    for r in reaped:
                        m.JOBS_REAPED.labels(r.outcome).inc()
                        dead = r.outcome == "dead"
                        log.warning("visibility timeout expired", extra={
                            "job_id": r.job_id, "attempts": r.attempts, "outcome": r.outcome})
                        self.writer.submit(Op(
                            r.job_id, "dead" if dead else "queued", r.attempts,
                            "dead" if dead else "visibility_timeout",
                            detail="worker crashed or lost heartbeat",
                            error="visibility timeout expired" if dead else None))
                    if len(reaped) < 500:
                        break
                while self.rq.promote(500) == 500:
                    pass
            except redis.RedisError:
                log.exception("maintenance failed")


def main() -> None:
    settings = Settings.from_env()
    setup_logging(settings.log_level)
    rq = RelaydQueue(make_redis(settings), settings.key_prefix, settings.visibility_timeout_ms)
    pool = make_pool(settings, 1, 4)
    init_schema(pool)
    start_http_server(settings.metrics_port)
    worker = Worker(settings, rq, pool)
    done = threading.Event()

    def _sig(*_):
        done.set()

    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT, _sig)
    worker.start()
    done.wait()
    worker.stop(timeout=25)


if __name__ == "__main__":
    main()
