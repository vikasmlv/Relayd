#!/usr/bin/env python3
"""Chaos test: SIGKILL workers while jobs are in flight, then PROVE no job was lost.

Pass criteria (all computed from Postgres, not from what the workers claim):
    submitted == succeeded + dead          (nothing stuck, nothing missing)
    job_results rows == succeeded          (every success recorded exactly once)
Duplicate executions are EXPECTED (at-least-once) and are reported, not hidden.

Docker mode  : start the stack with short timeouts first, e.g.
    VISIBILITY_TIMEOUT_MS=5000 HEARTBEAT_INTERVAL_MS=1500 RECONCILE_GRACE_S=10 make reset
Local mode   : needs only redis + postgres running; spawns everything itself.
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import threading
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from cluster import Api, make_cluster  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["docker", "local"], default="docker")
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--jobs", type=int, default=4000)
    ap.add_argument("--work-ms", type=int, default=250, help="simulated work per job")
    ap.add_argument("--workers", type=int, default=5)
    ap.add_argument("--kills", type=int, default=6)
    ap.add_argument("--kill-interval", type=float, default=3.0)
    ap.add_argument("--max-retries", type=int, default=5)
    ap.add_argument("--redis-restart", action="store_true", help="docker mode: also kill redis mid-run")
    ap.add_argument("--timeout", type=int, default=300)
    a = ap.parse_args()

    port = int(a.api.rsplit(":", 1)[1])
    cluster = make_cluster(a.mode, port, env={
        "VISIBILITY_TIMEOUT_MS": "5000", "HEARTBEAT_INTERVAL_MS": "1500",
        "RECONCILE_GRACE_S": "10", "RECONCILE_INTERVAL_S": "3", "LOG_LEVEL": "WARNING"})
    try:
        cluster.start_services()
        api = Api(a.api)
        api.wait_healthy()
        cluster.start_workers(a.workers)

        prefix = f"chaos-{int(time.time())}-{uuid.uuid4().hex[:6]}-"
        print(f"[chaos] prefix={prefix} jobs={a.jobs} workers={a.workers} mode={a.mode}")

        t_start = time.time()
        for i in range(0, a.jobs, 500):
            api.submit_batch([{
                "idempotency_key": f"{prefix}{n}", "type": "sleep",
                "payload": {"ms": a.work_ms}, "priority": random.randint(0, 9),
                "max_retries": a.max_retries,
            } for n in range(i, min(i + 500, a.jobs))])
        print(f"[chaos] submitted {a.jobs} jobs in {time.time() - t_start:.1f}s")

        kills_done, kills_with_pending = [], 0
        stop = threading.Event()

        def terminal(st):
            return st.get("succeeded", 0) + st.get("dead", 0)

        def killer():
            nonlocal kills_with_pending
            for k in range(a.kills):
                if stop.wait(a.kill_interval):
                    return
                pending = a.jobs - terminal(api.stats(prefix)["postgres"])
                victim = cluster.kill_random_worker()
                kills_done.append({"t": round(time.time() - t_start, 1), "victim": victim, "pending": pending})
                if pending > 0:
                    kills_with_pending += 1
                print(f"[chaos] kill #{k+1}: {victim}  (pending jobs={pending})")
                if a.redis_restart and k == a.kills // 2:
                    print("[chaos] restarting REDIS")
                    cluster.restart_redis()
                time.sleep(0.5)
                cluster.ensure_workers(a.workers)

        th = threading.Thread(target=killer, daemon=True)
        th.start()

        deadline = time.time() + a.timeout
        st = {}
        while time.time() < deadline:
            st = api.stats(prefix)["postgres"]
            print(f"[chaos] {int(time.time() - t_start):>4}s  {st}")
            if terminal(st) >= a.jobs and not th.is_alive():
                break
            time.sleep(2)
        stop.set()
        th.join(5)
        # let late duplicate executions land before we count
        time.sleep(3)

        final = api.stats(prefix)
        st, ev = final["postgres"], final["evidence"]
        succeeded, dead = st.get("succeeded", 0), st.get("dead", 0)
        stuck = a.jobs - succeeded - dead
        report = {
            "mode": a.mode, "workers": a.workers, "work_ms": a.work_ms,
            "submitted": a.jobs, "succeeded": succeeded, "dead": dead,
            "lost_or_stuck": stuck, "status_breakdown": st,
            "job_results_rows": ev["results_rows"],
            "duplicate_executions": ev["succeeded_events"] - ev["results_rows"],
            "visibility_timeouts_recovered": ev["visibility_timeouts"],
            "reconciler_fixes": ev["reconciled"],
            "kills_performed": len(kills_done), "kills_while_jobs_pending": kills_with_pending,
            "kills": kills_done, "wall_seconds": round(time.time() - t_start, 1),
        }
        report["PASS"] = bool(stuck == 0 and ev["results_rows"] == succeeded
                              and kills_with_pending >= 1)
        out = Path(__file__).parent / "results"
        out.mkdir(exist_ok=True)
        path = out / f"chaos-{int(time.time())}.json"
        path.write_text(json.dumps(report, indent=2))
        print(json.dumps({k: v for k, v in report.items() if k != "kills"}, indent=2))
        print(f"[chaos] report saved: {path}")
        if kills_with_pending == 0:
            print("[chaos] WARNING: no kill happened while jobs were pending; increase --jobs/--work-ms")
        print("[chaos] RESULT:", "PASS" if report["PASS"] else "FAIL")
        return 0 if report["PASS"] else 1
    finally:
        cluster.close()


if __name__ == "__main__":
    sys.exit(main())
