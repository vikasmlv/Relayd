"""Core queue semantics, against a real Redis (Lua needs the real thing)."""
import threading
import time

from conftest import new_id


def test_enqueue_is_idempotent(q):
    jid = new_id()
    assert q.enqueue(jid) is True
    assert q.enqueue(jid) is False
    assert q.depths()["ready"] == 1


def test_priority_then_fifo(q):
    low1, low2, high, mid = new_id(), new_id(), new_id(), new_id()
    q.enqueue(low1, priority=1)
    time.sleep(0.003)
    q.enqueue(low2, priority=1)
    q.enqueue(high, priority=9)
    q.enqueue(mid, priority=5)
    order = [q.dequeue("w", 1)[0].id for _ in range(4)]
    assert order == [high, mid, low1, low2]


def test_dequeue_makes_job_invisible_and_counts_attempt(q):
    jid = new_id()
    q.enqueue(jid, payload={"a": 1}, job_type="x", max_retries=2)
    [job] = q.dequeue("w1")
    assert (job.id, job.attempts, job.payload, job.type, job.max_retries) == (jid, 1, {"a": 1}, "x", 2)
    assert q.dequeue("w2") == []
    assert q.depths()["inflight"] == 1


def test_no_double_delivery_under_concurrency(q):
    ids = {new_id() for _ in range(300)}
    q.enqueue_many([{"job_id": i} for i in ids])
    got, lock = [], threading.Lock()

    def worker(n):
        while True:
            jobs = q.dequeue(f"w{n}", 7)
            if not jobs:
                return
            with lock:
                got.extend(j.id for j in jobs)

    ts = [threading.Thread(target=worker, args=(n,)) for n in range(10)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert len(got) == len(ids) == len(set(got))      # each exactly once
    assert set(got) == ids


def test_ack_removes_job(q, rds):
    jid = new_id()
    q.enqueue(jid)
    [job] = q.dequeue("w")
    assert q.ack(jid, job.token) is True
    assert q.depths() == {"ready": 0, "delayed": 0, "inflight": 0, "dlq": 0}
    assert rds.exists(f"t:job:{jid}") == 0


def test_visibility_timeout_requeues_after_crash(q):
    jid = new_id()
    q.enqueue(jid)
    [first] = q.dequeue("crashing-worker")        # never acked = crash
    assert q.reap() == []                         # not expired yet
    time.sleep(1.2)
    [r] = q.reap()
    assert (r.job_id, r.outcome, r.attempts) == (jid, "requeued", 1)
    [second] = q.dequeue("healthy-worker")
    assert second.id == jid and second.attempts == 2


def test_heartbeat_extends_visibility(q):
    jid = new_id()
    q.enqueue(jid)
    [job] = q.dequeue("w")
    for _ in range(4):                            # 4 x 0.5s > 1s timeout
        time.sleep(0.5)
        assert q.heartbeat([(jid, job.token)]) == [True]
        assert q.reap() == []
    assert q.ack(jid, job.token)


def test_stale_lease_is_fenced_off(q):
    jid = new_id()
    q.enqueue(jid)
    [a] = q.dequeue("A")
    time.sleep(1.2)
    q.reap()
    [b] = q.dequeue("B")
    assert b.token != a.token
    # slow worker A wakes up: everything it tries must be rejected
    assert q.heartbeat([(jid, a.token)]) == [False]
    assert q.ack(jid, a.token) is False
    assert q.nack(jid, a.token, 0) == "stale"
    assert q.depths()["inflight"] == 1            # B still owns it
    assert q.ack(jid, b.token) is True


def test_nack_goes_to_delayed_then_promoted(q):
    jid = new_id()
    q.enqueue(jid, max_retries=3)
    [job] = q.dequeue("w")
    assert q.nack(jid, job.token, 300) == "retry"
    assert q.depths()["delayed"] == 1 and q.dequeue("w") == []
    assert q.promote() == 0                       # too early
    time.sleep(0.35)
    assert q.promote() == 1
    [again] = q.dequeue("w")
    assert again.id == jid and again.attempts == 2


def test_dlq_after_max_retries(q):
    jid = new_id()
    q.enqueue(jid, max_retries=2)                 # 1 try + 2 retries = 3 attempts
    results = []
    for _ in range(3):
        [job] = q.dequeue("w")
        results.append(q.nack(jid, job.token, 0))
        q.promote()
    assert results == ["retry", "retry", "dead"]
    assert q.depths()["dlq"] == 1 and q.dlq_ids() == [jid]
    assert q.dequeue("w") == []


def test_enqueue_refuses_job_sitting_in_dlq(q):
    jid = new_id()
    q.enqueue(jid, max_retries=0)
    [job] = q.dequeue("w")
    assert q.nack(jid, job.token, 0) == "dead"
    assert q.enqueue(jid) is False                # replay must remove from DLQ first
    q.dlq_remove(jid)
    assert q.enqueue(jid) is True


def test_poison_pill_ends_in_dlq_via_reaper(q):
    """A job that kills every worker must not loop forever."""
    jid = new_id()
    q.enqueue(jid, max_retries=1)
    outcomes = []
    for _ in range(2):
        q.dequeue("victim")
        time.sleep(1.1)
        outcomes += [r.outcome for r in q.reap()]
    assert outcomes == ["requeued", "dead"]
    assert q.depths()["dlq"] == 1


def test_heartbeat_unknown_job_is_false(q):
    assert q.heartbeat([("nope", "1")]) == [False]
