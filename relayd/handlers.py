"""Job handlers. A handler receives the Job and returns a JSON-able result.
Raising any exception = failure => retry with backoff => eventually DLQ.

Handlers MUST be idempotent: delivery is at-least-once. The framework gives
you job.id as the idempotency token; the result row in `job_results` is
written with ON CONFLICT DO NOTHING in the same transaction as the status
update, so a duplicate delivery can never double-record the outcome.
"""
from __future__ import annotations

import os
import random
import time
from typing import Callable

from .queue import Job

Handler = Callable[[Job], dict]


def noop(job: Job) -> dict:
    return {"ok": True}


def sleep(job: Job) -> dict:
    """Simulates work: payload {"ms": 100}."""
    time.sleep(float(job.payload.get("ms", 100)) / 1000.0)
    return {"slept_ms": job.payload.get("ms", 100)}


def flaky(job: Job) -> dict:
    """Fails with probability payload.fail_rate (default 0.5)."""
    if random.random() < float(job.payload.get("fail_rate", 0.5)):
        raise RuntimeError("simulated transient failure")
    return {"ok": True, "attempt": job.attempts}


def always_fail(job: Job) -> dict:
    raise RuntimeError("this job always fails (DLQ demo)")


def fail_n_times(job: Job) -> dict:
    """Fails for the first payload.n attempts, then succeeds (retry demo)."""
    if job.attempts <= int(job.payload.get("n", 2)):
        raise RuntimeError(f"failing on attempt {job.attempts}")
    return {"ok": True, "attempt": job.attempts}


def poison(job: Job) -> dict:
    """Kills the whole worker process (poison pill demo). Opt-in only."""
    if os.environ.get("ALLOW_CRASH_HANDLER", "").lower() in ("1", "true", "yes"):
        os._exit(137)
    raise RuntimeError("poison handler disabled (set ALLOW_CRASH_HANDLER=1)")


HANDLERS: dict[str, Handler] = {
    "noop": noop,
    "sleep": sleep,
    "flaky": flaky,
    "always_fail": always_fail,
    "fail_n_times": fail_n_times,
    "poison": poison,
}
