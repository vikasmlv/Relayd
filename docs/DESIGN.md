# Design notes (read before any interview)

## 1. Why Redis + Postgres
- **Redis**: atomic Lua over several sorted sets; O(log n) pop-by-score; visibility deadline = score.
- **Postgres**: durable truth, `UNIQUE(idempotency_key)`, history, easy admin queries.
- Redis can be wiped and rebuilt from Postgres (reconciler). The reverse is not true. That is why "zero loss" is defensible.

## 2. Redis data model
| Key | Type | Score / content |
|---|---|---|
| `relayd:ready` | ZSET | `(9 - priority) * 1e13 + enqueue_ms` (lowest pops first = highest priority, FIFO inside) |
| `relayd:delayed` | ZSET | `run_at_ms` for backoff retries |
| `relayd:inflight` | ZSET | visibility deadline ms |
| `relayd:dlq` | ZSET | failed_at ms |
| `relayd:job:<id>` | HASH | payload, type, priority, max_retries, attempts, lease, worker |
| `relayd:lease_seq` | STRING | INCR counter = fencing token source |

Why one ZSET for priority instead of 10 lists: one atomic pop, FIFO within priority, no polling loop over lists.
Strict priority can starve low priority; fine for this scope, aging is the known extension.
Double precision is exact up to 2^53 (about 9e15); our max score is about 9.2e13.

Time is taken from Redis `TIME` inside every script, so there is **one clock** and worker clock skew cannot break visibility.

## 3. Lifecycle and attempt counting
`attempts` is incremented at dequeue. A job may run `max_retries + 1` times. A crash (reaped lease) consumes an attempt,
so a poison pill that kills workers ends in the DLQ instead of looping forever.
Reaped jobs go straight back to `ready` (the worker crashed, not the job); handler failures go through backoff.

## 4. Fencing token
Lease token = `INCR lease_seq`, stored in the job hash. heartbeat/ack/nack require the token to match.
Scenario: worker A stalls, lease expires, B gets the job. A wakes up and tries to ack: rejected (`relayd_lease_lost_total`).
Postgres writes use `WHERE attempts <= :attempt`, so a late writer cannot move a job's state backwards.

## 5. Ordering that gives at-least-once
Worker: handler runs -> **commit** status + result + event to Postgres (batched) -> **then** Redis ack.
- Crash before commit: job still inflight, reaped, redelivered.
- Crash between commit and ack: redelivered; result row already exists, `ON CONFLICT DO NOTHING` absorbs the duplicate.
- Postgres down: batch fails, no ack, jobs are released from heartbeating and reaped later.
- Redis down at ack time: same, redelivered later.

## 6. Idempotency, two layers
1. Submit: `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING`, then return the existing job. Enqueue happens only for newly created rows, and the Lua enqueue is itself idempotent.
2. Processing: exactly-once delivery is impossible; at-least-once + idempotent consumer = effectively-once. `job_results.job_id` is the PK.

## 7. Failure matrix
| Failure | Behaviour | Why nothing is lost |
|---|---|---|
| Worker SIGKILL mid-job | lease expires after visibility timeout, reaper requeues | job stayed in `inflight` ZSET |
| Worker hung / network partition | heartbeats stop (or capped by MAX_JOB_RUNTIME_S), reaper requeues, old worker fenced | token check |
| API dies after INSERT, before enqueue | row is `queued` in PG, not in Redis | reconciler re-enqueues |
| Redis restart (<=1 s AOF loss) or FLUSHALL | missing jobs re-added with attempts preserved | PG is truth |
| Postgres down | API returns 5xx (nothing accepted); workers cannot commit so they do not ack | no ack without durable state |
| Duplicate client POST | same job_id, no second enqueue | UNIQUE key |
| Slow worker finishes after reap | ack/nack rejected, result insert is a no-op | fencing + PK |
| Poison job | each crash consumes an attempt -> DLQ | attempts counted at dequeue |
| Retry storm after outage | full-jitter backoff spreads retries | jitter |

**Honest gap**: the reconciler race. If it reads a stale `queued` row at the instant a worker finishes, it may enqueue a duplicate execution. Grace period makes this rare; idempotent consumers make it harmless.

## 8. Why Python threads, and the throughput levers
Handlers are I/O-like in real systems, so threads are OK. Throughput levers used: batch dequeue, local prefetch buffer,
batched Postgres writes (one transaction per 50 ms window), pipelined Redis acks, `/jobs/batch` for ingest.
Bottleneck candidates when you measure: Postgres write rate, Python GIL per worker container, Redis single thread, laptop CPU.
Report what you measure; do not tune the claim, tune the system.

## 9. Redis vs SQS vs Kafka
| | Relayd | SQS | Kafka |
|---|---|---|---|
| Visibility timeout | built (Lua) | built-in | no (offset commit model) |
| Priority | native | separate queues | separate topics |
| Delayed retry | any delay | max 15 min | awkward |
| Replay | DLQ replay API | DLQ redrive | rewind offsets |
| Ordering | priority+FIFO approx | FIFO queues optional | per-partition strict |
| Ops burden | yours | none | high |

## 10. If this were production
SQS or managed Redis with replicas + Sentinel; per-tenant idempotency keys with TTL; priority aging; outbox pattern for the
API's two-step write; OpenTelemetry tracing with job_id; autoscaling workers on `ready` depth and oldest-job age.
