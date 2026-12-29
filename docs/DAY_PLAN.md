# 12-day plan (code is already written; your job is to OWN it)

Rule for every day: run the tests, then **break something on purpose** and explain what happened. If you cannot explain a
line of Lua in an interview, you do not own it yet. Re-type the important parts yourself on days 2, 4 and 5.

| Day | Goal | Do this | Done when |
|---|---|---|---|
| 1 | Environment + big picture | Install Docker, Python 3.12. Run local redis/postgres, `pytest`. Read README + docs/DESIGN.md. Draw the state diagram on paper without looking. | 32 tests green; you can draw the lifecycle from memory |
| 2 | Core queue (Milestone 1) | Read every `lua/*.lua` + `queue.py`. In `redis-cli` run `EVAL` of enqueue/dequeue by hand. Re-type `dequeue.lua` and `ack.lua` from scratch. | You can explain why pop+inflight+lease must be one script |
| 3 | Postgres + API (M2) | Read `init.sql`, `db.py`, `api.py`. Submit with curl, repeat the same key, inspect rows with psql. Add a `GET /jobs?status=` endpoint + test. | Dedup behaviour explained incl. batch duplicates |
| 4 | Worker (M3a) | Read `worker.py` top to bottom. Add a new handler of your own. Run one worker, submit 100 `sleep` jobs, watch `/stats`. | You can explain fetcher / executors / state writer split |
| 5 | Visibility, heartbeat, fencing (M3b) | Read the crash/heartbeat/fencing tests. Run a worker, `kill -9` it mid-job, watch the job reappear (`/jobs/{id}` events). Change timeouts, observe. | You can explain the lease token with the A/B stale worker story |
| 6 | Retries + DLQ (M4) | Submit `fail_n_times`, `always_fail`. Watch backoff in logs. Replay from DLQ. Write one more test (e.g. cap respected). | Backoff math + full jitter explained with numbers |
| 7 | Reconciler + metrics (M5) | `FLUSHALL` Redis while jobs are queued and watch the reconciler heal. Open Prometheus, write the 3 queries from README. | You can explain the reconciler race honestly |
| 8 | Docker Compose | `make up`, scale to 5 workers, check Prometheus targets (workers discovered via DNS). Fix whatever breaks on YOUR machine. | 5 workers visible in Prometheus; stack survives `docker compose restart` |
| 9 | Load testing (M6a) | Short-timeout env, `make reset`, `make drain` three times, Locust batch + single. Record machine specs. Fill the Results table. | 3 runs recorded, median chosen |
| 10 | Chaos testing (M6b) | `make chaos` 3 times, then with `--redis-restart`. Read the JSON. Try `--kills 12 --work-ms 500`. | Reports with `lost_or_stuck = 0` saved, or bugs found and fixed |
| 11 | Resume + polish | Update resume bullets with YOUR numbers. Add architecture diagram image, CI badge, results table to README. Push to GitHub, CI green. | README answers "what, why, how fast, how safe" |
| 12 | Interview drill (+ optional AWS) | Do INTERVIEW_QA.md out loud with a timer. Optional: run the compose stack on an EC2 free-tier instance for a demo (do NOT benchmark there). | You survive 3 follow-ups deep on any component |

## Resume bullets: edit to match evidence
- "5 worker nodes": say "5 worker containers" unless you really used 5 machines.
- "2,000+ jobs/sec": only if `processed_jobs_per_sec` from your drain reports (handler `noop`) is >= 2000 on your hardware.
  If you got 1,400, the bullet says 1,400. Mention the handler and that it is a single-host Docker setup if asked.
- "zero job loss": chaos report shows `lost_or_stuck: 0`, `kills_while_jobs_pending >= 1`; quote the number of kills you actually did.
