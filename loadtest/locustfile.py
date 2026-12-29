"""API ingest load test.

    # single-job POSTs
    locust -f loadtest/locustfile.py --host http://localhost:8000 SingleSubmitUser \
           --headless -u 100 -r 20 -t 60s --csv loadtest/results/single
    # 50-job batches
    locust -f loadtest/locustfile.py --host http://localhost:8000 BatchSubmitUser \
           --headless -u 50 -r 10 -t 60s --csv loadtest/results/batch

This measures how fast the API can ACCEPT jobs (Postgres insert + Redis enqueue),
which is different from how fast workers PROCESS them (see drain_benchmark.py).
Run with API_WORKERS=4 to use several uvicorn processes.
"""
import random
import uuid

from locust import HttpUser, between, task


def job():
    return {
        "idempotency_key": f"locust-{uuid.uuid4()}",
        "type": "noop",
        "priority": random.randint(0, 9),
        "max_retries": 3,
        "payload": {"n": random.randint(1, 1000)},
    }


class SingleSubmitUser(HttpUser):
    wait_time = between(0, 0.01)

    @task
    def submit(self):
        self.client.post("/jobs", json=job(), name="POST /jobs")


class BatchSubmitUser(HttpUser):
    wait_time = between(0, 0.01)

    @task
    def submit_batch(self):
        self.client.post("/jobs/batch", json={"jobs": [job() for _ in range(50)]}, name="POST /jobs/batch (50)")
