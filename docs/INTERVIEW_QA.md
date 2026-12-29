# Interview Q&A (Amazon style) by milestone

Answer format that works: **decision, why, tradeoff, failure case.** Keep each answer under 90 seconds.

## M1: Core queue (Redis + Lua)

**Q1. How do you make sure two workers never get the same job?**
Dequeue is one Lua script: `ZPOPMIN` from ready, `ZADD` to inflight, bump attempts and write the lease, all in one atomic step. Redis runs a script without interleaving other commands, so a job can leave `ready` only once. I tested it with 10 threads pulling 300 jobs: each delivered exactly once.

**Q2. Why Lua and not MULTI/EXEC or WATCH?**
MULTI cannot branch on values read inside the transaction (e.g. "retry or DLQ depending on attempts"). WATCH needs optimistic retry loops that degrade under contention. Lua gives read-decide-write atomically in one round trip. Tradeoff: scripts block Redis, so they must stay short and O(small).

**Q3. How is priority implemented, and what is its weakness?**
One ZSET with score `(9 - priority) * 1e13 + enqueue_ms`: lowest score pops first, so higher priority first and FIFO inside a level. Weakness: strict priority can starve low priority under sustained high-priority load. Fix: priority aging or weighted fair dequeue.

**Q4. Why take time from Redis `TIME` instead of the worker's clock?**
Visibility deadlines compare against "now". If workers have skewed clocks, one worker could shorten or lengthen leases. One clock source (Redis) removes skew from the correctness argument.

**Q5. What happens at scale, e.g. 100x more jobs?**
Single Redis thread becomes the limit. Options: shard queues by job-id hash across Redis nodes (each shard has its own scripts, no cross-shard Lua), or move to SQS. Cluster mode needs hash tags because scripts touch multiple keys.

## M2: Postgres, API, idempotency

**Q1. Why store jobs in Postgres at all, if Redis is the queue?**
Redis is fast but its durability is weaker (AOF everysec loses up to ~1 s). Postgres is the source of truth for state and history; Redis is rebuildable from it. It also gives the UNIQUE constraint for idempotent submit and easy admin queries.

**Q2. The API writes Postgres then Redis. What if it crashes in between?**
The job exists in Postgres as `queued` but not in Redis. The reconciler periodically finds old non-terminal rows and calls the idempotent enqueue. The alternative is the outbox pattern; the reconciler is a simpler version of that idea. I chose "DB first" so I never accept a job I could lose.

**Q3. How does the idempotency key work, and what are its limits?**
`INSERT ... ON CONFLICT (idempotency_key) DO NOTHING`, then return the existing job (HTTP 200). Redis enqueue only happens for newly created rows. Limits: key is global, never expires, and does not compare payloads (same key with a different payload returns the old job). Production: per-tenant keys, TTL, payload hash check.

**Q4. Exactly-once delivery?**
Not achievable in a distributed system with failures. I provide at-least-once delivery and make the consumer idempotent (`job_results` PK, `ON CONFLICT DO NOTHING`), which gives effectively-once outcomes. Handlers that call external systems need their own idempotency key (we pass `job.id`).

## M3: Workers, visibility timeout, heartbeat, fencing

**Q1. Walk me through a worker crashing mid-job.**
The job sits in `inflight` with a deadline = lease start + visibility timeout, extended by heartbeats. After the crash heartbeats stop, the deadline passes, and any worker's reaper script moves the job back to `ready` (attempts already counted). Another worker picks it up. My chaos test SIGKILLs workers and checks `submitted == succeeded + dead` in Postgres.

**Q2. Why heartbeats if there is a visibility timeout?**
A fixed timeout forces a tradeoff: short means long jobs get stolen while healthy, long means slow recovery after a crash. Heartbeats let me keep the timeout short (fast recovery) while long jobs stay leased. Heartbeat interval is validated at startup to be at most half the timeout.

**Q3. What if a worker is alive but stalled (GC pause, network partition) and the job is given to another worker?**
Two workers may briefly run the same job (at-least-once allows it). Fencing: each lease has a monotonically increasing token; ack/nack/heartbeat from the old token are rejected, and Postgres updates are guarded by `attempts`. The result insert is idempotent. So the late worker cannot corrupt state.

**Q4. What if the handler hangs forever?**
Python cannot kill a thread, so after `MAX_JOB_RUNTIME_S` the worker stops heartbeating that job; the lease expires and the job is redelivered (and eventually DLQ'd if it keeps hanging). In production I would run handlers in subprocesses with hard timeouts.

**Q5. Why commit to Postgres before acking in Redis?**
Ordering decides the failure mode. Ack first then crash = job lost. Commit first then crash = duplicate delivery, which idempotency absorbs. I always pick duplicate over loss.

## M4: Retries and DLQ

**Q1. Why exponential backoff with jitter?**
Backoff gives a struggling dependency time to recover; jitter stops all failed jobs from retrying at the same instant (thundering herd). I use full jitter: `uniform(0, min(cap, base * 2^(n-1)))`, which the AWS architecture blog shows gives the least total work under contention.

**Q2. How many attempts does `max_retries=3` mean?**
Four executions: the first try plus three retries. `attempts` increments at dequeue; DLQ when `attempts > max_retries`.

**Q3. How do you handle poison pills?**
Reaped (crashed) attempts count too, so a job that kills workers still ends in the DLQ instead of crash-looping forever. DLQ jobs keep `last_error` and full event history for diagnosis.

**Q4. How does replay work and what can go wrong?**
Replay sets Postgres `dead -> queued`, resets attempts, removes the DLQ entry in Redis and enqueues again. If the process dies after the DB update, the reconciler finishes the job. Risk: replaying before fixing the bug just fails again; replay-all on thousands of jobs needs rate limiting.

## M5: Reconciler, metrics

**Q1. What exactly does the reconciler guarantee, and where is it weak?**
Every non-terminal job older than a grace period is either already in a Redis structure or gets re-enqueued with its attempt count. Weakness: it can race with a worker finishing a job and enqueue a duplicate execution; the grace period makes that rare and idempotent consumers make it harmless. Also, it scans Postgres, so it needs the `(status, updated_at)` index and a batch limit.

**Q2. Which metrics would you alert on?**
Oldest job age in `ready` (not just depth), DLQ growth rate, `lease_lost_total` and `jobs_reaped_total` rate (workers unhealthy), retry ratio, handler p95/p99, reconciler fixes (any non-zero means a durability gap was hit). Depth alone is misleading: a deep queue that drains fast is fine.

**Q3. How would you autoscale workers?**
On oldest-job age and ready depth per worker, with cooldowns. Scale-in must be graceful: SIGTERM stops fetching, finishes leased jobs, flushes state (implemented in `Worker.stop`).

## M6: Load and chaos testing

**Q1. How did you measure throughput and is the number trustworthy?**
Drain benchmark: preload N jobs with workers stopped, start 5 workers, throughput = N / (last durable result time - first start time) using Postgres `clock_timestamp()`. Caveats I state up front: `noop` handler, single host, my hardware specs. With a real handler, throughput is capped by workers x concurrency / handler time.

**Q2. How do you prove "zero job loss"?**
Chaos test: SIGKILL random worker containers while jobs are in flight, restart them, wait, then count in Postgres: `submitted == succeeded + dead` and one result row per succeeded job. It also reports visibility-timeout recoveries and duplicate executions, so the evidence shows the mechanism worked, not just that nothing happened.

**Q3. Where is the real bottleneck?**
I would answer from my own run: check CPU of worker containers (GIL), Postgres write rate, and Redis `INFO commandstats`. Typically Python workers hit the GIL first, then Postgres commits. Levers I used: batching dequeue, batching DB writes, pipelining acks.

**Q4. What breaks if Redis dies?**
Workers cannot dequeue/ack; the API still accepts jobs (stored in Postgres, flagged `enqueue_pending`). When Redis returns (AOF replay, up to ~1 s lost), leases of in-flight jobs expire and are reaped, and the reconciler re-adds anything missing. Not handled: automatic failover. Next step is Sentinel or ElastiCache with a replica.

**Q5. Design this for 10x scale / multi-region.**
Shard by job-id across Redis nodes, partition Postgres by time or tenant, batch more aggressively, scale workers on queue age. Multi-region: active/passive per region with region-local queues; cross-region idempotency keys need a global store or deterministic routing by key.
