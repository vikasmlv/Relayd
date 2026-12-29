import time

from relayd.queue import RelaydQueue
from relayd.reconciler import reconcile_once
from relayd import db
from psycopg.types.json import Jsonb


def insert_pg_only(pool, key, status="queued", attempts=0):
    with pool.connection() as conn:
        row = db.insert_jobs(conn, [{"idempotency_key": key, "type": "noop", "priority": 5,
                                     "payload": {}, "max_retries": 3}])[0]
        if status != "queued" or attempts:
            conn.execute("UPDATE jobs SET status=%s, attempts=%s WHERE id=%s", (status, attempts, row["id"]))
        conn.execute("UPDATE jobs SET updated_at = now() - interval '1 hour' WHERE id=%s", (row["id"],))
    return row["id"]


def test_reenqueues_job_that_never_reached_redis(pool, rds):
    """API crashed between INSERT and enqueue."""
    rq = RelaydQueue(rds, "t")
    jid = insert_pg_only(pool, "orphan")
    assert rq.depths()["ready"] == 0
    assert reconcile_once(pool, rq, grace_s=30, batch=100) == 1
    assert rq.depths()["ready"] == 1
    assert reconcile_once(pool, rq, grace_s=30, batch=100) == 0   # idempotent
    [job] = rq.dequeue("w")
    assert job.id == str(jid)


def test_recovers_from_total_redis_loss_and_keeps_attempts(pool, rds):
    rq = RelaydQueue(rds, "t")
    jid = insert_pg_only(pool, "was-retrying", status="retrying", attempts=2)
    rds.flushdb()                                    # Redis lost everything
    assert reconcile_once(pool, rq, 30, 100) == 1
    [job] = rq.dequeue("w")
    assert job.attempts == 3                          # attempts preserved (2) + this one


def test_skips_jobs_still_inside_redis_and_fresh_jobs(pool, rds):
    rq = RelaydQueue(rds, "t")
    jid = insert_pg_only(pool, "known")
    rq.enqueue(str(jid))                              # redis already has it
    with pool.connection() as conn:                    # fresh job (within grace)
        db.insert_jobs(conn, [{"idempotency_key": "fresh", "type": "noop", "priority": 5,
                               "payload": {}, "max_retries": 3}])
    assert reconcile_once(pool, rq, 30, 100) == 0
    assert rq.depths()["ready"] == 1
