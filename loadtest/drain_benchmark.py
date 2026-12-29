#!/usr/bin/env python3
"""End-to-end PROCESSING throughput benchmark (the number for your resume).

Method (no cheating):
  1. workers are stopped, N noop jobs are submitted -> they pile up in Redis
  2. W workers start; we poll Postgres until succeeded == N
  3. throughput = N / (last job_results row time - first 'started' event time)
     (timestamps come from Postgres clock_timestamp() at insert, i.e. measured
      at the durable store, not by the workers' own counters)
Also prints the best 1-second rate seen while polling (peak, NOT for resume).

Report the hardware you ran on next to the number. Handler = noop, so this
measures queue + Postgres overhead, not business logic.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from cluster import Api, make_cluster  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["docker", "local"], default="docker")
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--jobs", type=int, default=20000)
    ap.add_argument("--workers", type=int, default=5)
    ap.add_argument("--type", default="noop")
    ap.add_argument("--payload-ms", type=int, default=0, help="for --type sleep")
    ap.add_argument("--timeout", type=int, default=600)
    a = ap.parse_args()

    cluster = make_cluster(a.mode, int(a.api.rsplit(":", 1)[1]), env={"LOG_LEVEL": "WARNING"})
    try:
        cluster.start_services()
        api = Api(a.api)
        api.wait_healthy()
        cluster.stop_workers()
        prefix = f"bench-{int(time.time())}-{uuid.uuid4().hex[:6]}-"

        t0 = time.time()
        for i in range(0, a.jobs, 500):
            api.submit_batch([{
                "idempotency_key": f"{prefix}{n}", "type": a.type,
                "payload": {"ms": a.payload_ms} if a.type == "sleep" else {},
                "priority": 5, "max_retries": 3,
            } for n in range(i, min(i + 500, a.jobs))])
        submit_s = time.time() - t0
        print(f"[bench] submitted {a.jobs} jobs in {submit_s:.1f}s ({a.jobs / submit_s:.0f} jobs/s ingest)")

        cluster.start_workers(a.workers)
        samples, peak = [], 0.0
        deadline = time.time() + a.timeout
        while time.time() < deadline:
            done = api.stats(prefix)["postgres"].get("succeeded", 0)
            now = time.time()
            samples.append((now, done))
            old = [s for s in samples if now - s[0] >= 1.0]
            if old:
                peak = max(peak, (done - old[-1][1]) / (now - old[-1][0]))
            print(f"[bench] succeeded={done}/{a.jobs}")
            if done >= a.jobs:
                break
            time.sleep(1)

        ev = api.stats(prefix)
        # precise window straight from the durable store
        import psycopg, os
        dsn = os.environ.get("DATABASE_URL", "postgresql://relayd:relayd@localhost:5432/relayd")
        with psycopg.connect(dsn) as c:
            first, = c.execute(
                "SELECT extract(epoch from min(e.created_at)) FROM job_events e "
                "JOIN jobs j ON j.id=e.job_id WHERE e.event='started' AND starts_with(j.idempotency_key, %s)",
                (prefix,)).fetchone()
            last, n = c.execute(
                "SELECT extract(epoch from max(r.created_at)), count(*) FROM job_results r "
                "JOIN jobs j ON j.id=r.job_id WHERE starts_with(j.idempotency_key, %s)",
                (prefix,)).fetchone()
        window = float(last - first) if n else 0
        res = {
            "mode": a.mode, "workers": a.workers, "job_type": a.type, "jobs": a.jobs,
            "succeeded": ev["postgres"].get("succeeded", 0),
            "ingest_jobs_per_sec": round(a.jobs / submit_s),
            "processing_window_s": round(window, 2),
            "processed_jobs_per_sec": round(n / window, 1) if window else None,
            "peak_1s_jobs_per_sec_not_for_resume": round(peak, 1),
        }
        print(json.dumps(res, indent=2))
        out = Path(__file__).parent / "results"
        out.mkdir(exist_ok=True)
        (out / f"drain-{int(time.time())}.json").write_text(json.dumps(res, indent=2))
        return 0 if res["succeeded"] == a.jobs else 1
    finally:
        cluster.close()


if __name__ == "__main__":
    sys.exit(main())
