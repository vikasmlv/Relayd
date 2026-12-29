"""Redis-backed queue. Every state transition is ONE Lua script = atomic.

State machine of a job inside Redis:

    enqueue ──▶ ready ──dequeue──▶ inflight ──ack──▶ (deleted)
                  ▲                    │
                  │ reap (timeout)     ├──nack──▶ delayed ──promote──▶ ready
                  └────────────────────┤
                                       └──nack/reap (attempts exhausted)──▶ dlq
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Sequence

import redis

_LUA_DIR = Path(__file__).parent / "lua"


@dataclass(frozen=True)
class Job:
    id: str
    token: str          # lease / fencing token for this delivery
    attempts: int       # includes the current attempt (1-based)
    payload: dict
    type: str
    priority: int
    max_retries: int


@dataclass(frozen=True)
class Reaped:
    job_id: str
    outcome: str        # 'requeued' | 'dead'
    attempts: int


class RelaydQueue:
    def __init__(
        self,
        client: redis.Redis,
        prefix: str = "relayd",
        visibility_timeout_ms: int = 30_000,
    ) -> None:
        self.r = client
        self.prefix = prefix
        self.visibility_timeout_ms = visibility_timeout_ms
        self.k_ready = f"{prefix}:ready"
        self.k_delayed = f"{prefix}:delayed"
        self.k_inflight = f"{prefix}:inflight"
        self.k_dlq = f"{prefix}:dlq"
        self.k_seq = f"{prefix}:lease_seq"
        self.job_prefix = f"{prefix}:job:"
        load = lambda name: self.r.register_script(  # noqa: E731
            (_LUA_DIR / f"{name}.lua").read_text()
        )
        self._enqueue = load("enqueue")
        self._dequeue = load("dequeue")
        self._heartbeat = load("heartbeat")
        self._ack = load("ack")
        self._nack = load("nack")
        self._reap = load("reap")
        self._promote = load("promote")

    # ------------------------------------------------------------ producer
    def _enqueue_keys(self) -> list[str]:
        return [self.k_ready, self.k_delayed, self.k_inflight, self.k_dlq]

    def _enqueue_args(self, job_id, priority, max_retries, payload, attempts, job_type):
        return [
            self.job_prefix, job_id, int(priority), int(max_retries),
            json.dumps(payload, separators=(",", ":")), int(attempts), job_type,
        ]

    def enqueue(
        self, job_id: str, *, priority: int = 5, max_retries: int = 3,
        payload: dict | None = None, attempts: int = 0, job_type: str = "noop",
    ) -> bool:
        res = self._enqueue(
            keys=self._enqueue_keys(),
            args=self._enqueue_args(job_id, priority, max_retries, payload or {}, attempts, job_type),
        )
        return bool(res)

    def enqueue_many(self, jobs: Sequence[dict]) -> list[bool]:
        """Pipeline many enqueues in one network round trip (non-transactional;
        each script is still atomic on its own)."""
        if not jobs:
            return []
        pipe = self.r.pipeline(transaction=False)
        for j in jobs:
            self._enqueue(
                keys=self._enqueue_keys(),
                args=self._enqueue_args(
                    j["job_id"], j.get("priority", 5), j.get("max_retries", 3),
                    j.get("payload", {}), j.get("attempts", 0), j.get("job_type", "noop"),
                ),
                client=pipe,
            )
        return [bool(x) for x in pipe.execute()]

    # ------------------------------------------------------------ consumer
    def dequeue(self, worker_id: str, count: int = 1) -> list[Job]:
        rows = self._dequeue(
            keys=[self.k_ready, self.k_inflight, self.k_seq],
            args=[self.job_prefix, self.visibility_timeout_ms, count, worker_id],
        )
        jobs = []
        for id_, token, attempts, payload, jtype, prio, max_r in rows:
            jobs.append(Job(
                id=id_, token=token, attempts=int(attempts),
                payload=json.loads(payload), type=jtype,
                priority=int(prio), max_retries=int(max_r),
            ))
        return jobs

    def heartbeat(self, items: Sequence[tuple[str, str]]) -> list[bool]:
        """items = [(job_id, token), ...]. Returns True per job if lease still ours."""
        if not items:
            return []
        args: list = [self.job_prefix, self.visibility_timeout_ms]
        for jid, tok in items:
            args += [jid, tok]
        return [bool(x) for x in self._heartbeat(keys=[self.k_inflight], args=args)]

    def ack(self, job_id: str, token: str) -> bool:
        return bool(self._ack(keys=[self.k_inflight], args=[self.job_prefix, job_id, token]))

    def nack(self, job_id: str, token: str, delay_ms: int) -> str:
        return self._nack(
            keys=[self.k_inflight, self.k_delayed, self.k_dlq],
            args=[self.job_prefix, job_id, token, int(delay_ms)],
        )

    def finalize(
        self,
        acks: Iterable[tuple[str, str]],
        nacks: Iterable[tuple[str, str, int]],
    ) -> tuple[list[bool], list[str]]:
        """Ack/nack many jobs in one pipelined round trip."""
        acks, nacks = list(acks), list(nacks)
        if not acks and not nacks:
            return [], []
        pipe = self.r.pipeline(transaction=False)
        for jid, tok in acks:
            self._ack(keys=[self.k_inflight], args=[self.job_prefix, jid, tok], client=pipe)
        for jid, tok, delay in nacks:
            self._nack(
                keys=[self.k_inflight, self.k_delayed, self.k_dlq],
                args=[self.job_prefix, jid, tok, int(delay)], client=pipe,
            )
        res = pipe.execute()
        return [bool(x) for x in res[: len(acks)]], list(res[len(acks):])

    # --------------------------------------------------------- maintenance
    def reap(self, limit: int = 500) -> list[Reaped]:
        rows = self._reap(
            keys=[self.k_inflight, self.k_ready, self.k_dlq],
            args=[self.job_prefix, limit],
        )
        return [Reaped(i, o, int(a)) for i, o, a in rows]

    def promote(self, limit: int = 500) -> int:
        return int(self._promote(keys=[self.k_delayed, self.k_ready], args=[self.job_prefix, limit]))

    # ------------------------------------------------------------- admin
    def depths(self) -> dict[str, int]:
        pipe = self.r.pipeline(transaction=False)
        for k in (self.k_ready, self.k_delayed, self.k_inflight, self.k_dlq):
            pipe.zcard(k)
        ready, delayed, inflight, dlq = pipe.execute()
        return {"ready": ready, "delayed": delayed, "inflight": inflight, "dlq": dlq}

    def dlq_remove(self, job_id: str) -> None:
        """Drop a job from the DLQ (used before replay)."""
        pipe = self.r.pipeline(transaction=True)
        pipe.zrem(self.k_dlq, job_id)
        pipe.delete(self.job_prefix + job_id)
        pipe.execute()

    def dlq_ids(self, limit: int = 100) -> list[str]:
        return self.r.zrange(self.k_dlq, 0, limit - 1)
