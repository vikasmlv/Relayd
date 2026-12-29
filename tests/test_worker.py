"""End-to-end: API -> Redis -> Worker -> Postgres, including failure paths."""
import time

import pytest
from fastapi.testclient import TestClient

from relayd.api import create_app
from relayd.queue import RelaydQueue
from relayd.worker import Worker
from conftest import wait_for


@pytest.fixture()
def env(settings, pool, rds):
    rq = RelaydQueue(rds, settings.key_prefix, settings.visibility_timeout_ms)
    with TestClient(create_app(settings)) as client:
        yield settings, pool, rq, client


def start_worker(settings, rq, pool, wid="w", **kw):
    w = Worker(settings, rq, pool, worker_id=wid, **kw)
    w.start()
    return w


def status(client, jid):
    return client.get(f"/jobs/{jid}").json()["job"]["status"]


def submit(client, key, **kw):
    r = client.post("/jobs", json={"idempotency_key": key, **kw})
    return r.json()["job_id"]


def test_happy_path(env):
    s, pool, rq, client = env
    ids = [submit(client, f"j{i}", type="noop") for i in range(50)]
    w = start_worker(s, rq, pool)
    try:
        assert wait_for(lambda: client.get("/stats").json()["postgres"].get("succeeded") == 50)
    finally:
        w.stop(5)
    assert rq.depths() == {"ready": 0, "delayed": 0, "inflight": 0, "dlq": 0}
    with pool.connection() as c:
        assert c.execute("SELECT count(*) n FROM job_results").fetchone()["n"] == 50


def test_retry_with_backoff_then_success(env):
    s, pool, rq, client = env
    jid = submit(client, "retry-me", type="fail_n_times", payload={"n": 2}, max_retries=3)
    w = start_worker(s, rq, pool)
    try:
        assert wait_for(lambda: status(client, jid) == "succeeded")
    finally:
        w.stop(5)
    events = [e["event"] for e in client.get(f"/jobs/{jid}").json()["events"]]
    assert events.count("retry") == 2 and events[-1] == "succeeded"
    assert client.get(f"/jobs/{jid}").json()["job"]["attempts"] == 3


def test_dlq_and_replay(env):
    s, pool, rq, client = env
    jid = submit(client, "doomed", type="always_fail", max_retries=1)
    w = start_worker(s, rq, pool)
    try:
        assert wait_for(lambda: status(client, jid) == "dead")
        dlq = client.get("/dlq").json()
        assert dlq["total"] == 1 and dlq["jobs"][0]["id"] == jid
        assert "always fails" in dlq["jobs"][0]["last_error"]
        assert rq.depths()["dlq"] == 1

        # "fix the bug" (swap handler), then replay
        w.handlers = {**w.handlers, "always_fail": lambda job: {"fixed": True}}
        assert client.post(f"/dlq/{jid}/replay").status_code == 202
        assert wait_for(lambda: status(client, jid) == "succeeded")
    finally:
        w.stop(5)
    assert rq.depths()["dlq"] == 0
    events = [e["event"] for e in client.get(f"/jobs/{jid}").json()["events"]]
    assert "replayed" in events and events[-1] == "succeeded"


def test_worker_crash_job_is_redelivered(env):
    """Simulate SIGKILL: a 'worker' leases a job and vanishes without ack/heartbeat."""
    s, pool, rq, client = env
    jid = submit(client, "crash-victim", type="noop")
    [leased] = rq.dequeue("dead-worker")
    assert leased.id == jid
    w = start_worker(s, rq, pool, wid="healthy")
    try:
        assert wait_for(lambda: status(client, jid) == "succeeded", timeout=10)
    finally:
        w.stop(5)
    events = [e["event"] for e in client.get(f"/jobs/{jid}").json()["events"]]
    assert "visibility_timeout" in events
    assert client.get(f"/jobs/{jid}").json()["job"]["attempts"] == 2


def test_heartbeat_keeps_long_job_from_being_stolen(env):
    """Job runs 3s with a 1.5s visibility timeout: heartbeat must keep the lease."""
    s, pool, rq, client = env
    jid = submit(client, "long", type="sleep", payload={"ms": 3000})
    w1 = start_worker(s, rq, pool, wid="w1")
    w2 = start_worker(s, rq, pool, wid="w2")
    try:
        assert wait_for(lambda: status(client, jid) == "succeeded", timeout=15)
    finally:
        w1.stop(8); w2.stop(8)
    ev = [e["event"] for e in client.get(f"/jobs/{jid}").json()["events"]]
    assert ev.count("started") == 1 and "visibility_timeout" not in ev


def test_stuck_worker_loses_lease_and_result_is_fenced(env, monkeypatch):
    """w1 hangs beyond MAX_JOB_RUNTIME so heartbeats stop; w2 takes over.
    w1's late ack must be rejected, and the result still recorded once."""
    s, pool, rq, client = env
    from dataclasses import replace
    s_slow = replace(s, max_job_runtime_s=0.5)
    jid = submit(client, "stuck", type="sleep", payload={"ms": 4000})
    w1 = start_worker(s_slow, rq, pool, wid="w1")
    time.sleep(0.4)
    fast = {"sleep": lambda job: {"fast": True}}
    w2 = start_worker(s, rq, pool, wid="w2", handlers=fast)
    try:
        assert wait_for(lambda: status(client, jid) == "succeeded", timeout=15)
        time.sleep(4.5)   # let w1 finish its late attempt
    finally:
        w1.stop(8); w2.stop(8)
    with pool.connection() as c:
        assert c.execute("SELECT count(*) n FROM job_results WHERE job_id=%s", (jid,)).fetchone()["n"] == 1
    assert status(client, jid) == "succeeded"          # late writer did not regress state
    assert rq.depths() == {"ready": 0, "delayed": 0, "inflight": 0, "dlq": 0}


def test_high_priority_processed_first(env):
    s, pool, rq, client = env
    from dataclasses import replace
    seq = []
    handlers = {"noop": lambda job: seq.append(job.priority) or {}}
    for i in range(10):
        submit(client, f"lo{i}", priority=1)
    for i in range(10):
        submit(client, f"hi{i}", priority=9)
    s1 = replace(s, worker_concurrency=1, dequeue_batch=1, prefetch=1)
    w = start_worker(s1, rq, pool, handlers=handlers)
    try:
        assert wait_for(lambda: len(seq) == 20)
    finally:
        w.stop(5)
    assert seq[:10] == [9] * 10 and seq[10:] == [1] * 10
