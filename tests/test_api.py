import pytest
from fastapi.testclient import TestClient

from relayd.api import create_app


@pytest.fixture()
def client(settings, pool):
    with TestClient(create_app(settings)) as c:
        yield c


def body(key, **kw):
    return {"idempotency_key": key, "type": "noop", "payload": {"x": 1}, **kw}


def test_submit_creates_job_in_pg_and_redis(client):
    r = client.post("/jobs", json=body("k1", priority=9, max_retries=2))
    assert r.status_code == 202
    jid = r.json()["job_id"]
    assert client.get(f"/jobs/{jid}").json()["job"]["status"] == "queued"
    assert client.get("/stats").json()["redis"]["ready"] == 1


def test_idempotency_key_dedupes(client):
    a = client.post("/jobs", json=body("same"))
    b = client.post("/jobs", json=body("same"))
    assert (a.status_code, b.status_code) == (202, 200)
    assert a.json()["job_id"] == b.json()["job_id"]
    assert b.json()["deduplicated"] is True
    assert client.get("/stats").json()["redis"]["ready"] == 1      # enqueued once


def test_batch_with_duplicates_inside_and_across(client):
    client.post("/jobs", json=body("old"))
    r = client.post("/jobs/batch", json={"jobs": [body("a"), body("a"), body("old"), body("b")]})
    res = r.json()["results"]
    assert [x["deduplicated"] for x in res] == [False, True, True, False]
    assert res[0]["job_id"] == res[1]["job_id"]
    assert client.get("/stats").json()["redis"]["ready"] == 3      # old, a, b


def test_validation(client):
    assert client.post("/jobs", json=body("k", priority=10)).status_code == 422
    assert client.post("/jobs", json=body("k", max_retries=-1)).status_code == 422
    assert client.post("/jobs", json={"payload": {}}).status_code == 422
    assert client.get("/jobs/not-a-uuid").status_code == 422
    assert client.get("/jobs/00000000-0000-0000-0000-000000000000").status_code == 404


def test_metrics_and_health(client):
    assert client.get("/healthz").json() == {"status": "ok"}
    text = client.get("/metrics").text
    assert 'relayd_queue_depth{queue="ready"}' in text
    assert 'relayd_queue_depth{queue="dlq"}' in text


def test_replay_requires_dead_job(client):
    jid = client.post("/jobs", json=body("live")).json()["job_id"]
    assert client.post(f"/dlq/{jid}/replay").status_code == 409
