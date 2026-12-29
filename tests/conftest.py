import os
import uuid

import pytest
import redis

from relayd.queue import RelaydQueue

REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://localhost:6379/15")
DB_URL = os.environ.get("TEST_DATABASE_URL", "postgresql://relayd:relayd@localhost:5432/relayd_test")


@pytest.fixture()
def rds():
    c = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        c.ping()
    except redis.ConnectionError:
        pytest.skip("redis not available")
    c.flushdb()
    yield c
    c.flushdb()


@pytest.fixture()
def q(rds):
    return RelaydQueue(rds, prefix="t", visibility_timeout_ms=1000)


def new_id() -> str:
    return str(uuid.uuid4())


from relayd.config import Settings  # noqa: E402
from relayd import db as rdb  # noqa: E402


@pytest.fixture()
def settings(monkeypatch):
    monkeypatch.setenv("REDIS_URL", REDIS_URL)
    monkeypatch.setenv("DATABASE_URL", DB_URL)
    monkeypatch.setenv("KEY_PREFIX", "t")
    monkeypatch.setenv("VISIBILITY_TIMEOUT_MS", "1500")
    monkeypatch.setenv("HEARTBEAT_INTERVAL_MS", "300")
    monkeypatch.setenv("BACKOFF_BASE_MS", "50")
    monkeypatch.setenv("BACKOFF_CAP_MS", "200")
    monkeypatch.setenv("WORKER_CONCURRENCY", "4")
    monkeypatch.setenv("MAINTENANCE_INTERVAL_MS", "200")
    monkeypatch.setenv("POLL_INTERVAL_MS", "10")
    monkeypatch.setenv("WRITER_FLUSH_MS", "10")
    monkeypatch.setenv("LOG_LEVEL", "WARNING")
    return Settings.from_env()


@pytest.fixture()
def pool(settings, rds):
    try:
        p = rdb.make_pool(settings, 1, 6)
    except Exception:
        pytest.skip("postgres not available")
    rdb.init_schema(p)
    with p.connection() as c:
        c.execute("TRUNCATE job_results, job_events, jobs CASCADE")
    yield p
    p.close()


def wait_for(cond, timeout=15, interval=0.05):
    import time
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(interval)
    return False
