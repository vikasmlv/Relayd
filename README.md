# Relayd — Fault-Tolerant Distributed Job Scheduler

A distributed job scheduling system built with **FastAPI, Redis, PostgreSQL and AWS ECS Fargate**.

Relayd implements the core primitives behind reliable job queues:

- Priority-based job scheduling
- At-least-once delivery
- Visibility timeouts and worker heartbeats
- Fencing tokens to prevent stale workers
- Exponential backoff with jitter
- Dead Letter Queue (DLQ) and job replay
- Idempotent job submission and execution
- PostgreSQL-backed durability
- Automatic queue reconciliation

**Live API:** http://relayd-alb-308853316.ap-southeast-2.elb.amazonaws.com

**API Documentation:** [Swagger UI](http://relayd-alb-308853316.ap-southeast-2.elb.amazonaws.com/docs)

**Health Check:** [API Health](http://relayd-alb-308853316.ap-southeast-2.elb.amazonaws.com/healthz)

---

## 1. Architecture

### AWS Deployment Architecture

<p align="center">
  <img src="screenshots/11-relayd-architecture.png"
       alt="Relayd AWS Architecture"
       width="650">
</p>

Relayd is deployed on AWS using ECS Fargate, with managed Redis and PostgreSQL services.

### Main Components

| Component | Technology | Responsibility |
|---|---|---|
| API | FastAPI | Job submission and management |
| Queue | Amazon ElastiCache Redis | Priority queues and job scheduling |
| Database | Amazon RDS PostgreSQL | Durable job state and event history |
| Workers | ECS Fargate | Distributed job execution |
| Reconciler | ECS Fargate | Redis queue recovery |
| Load Balancer | AWS Application Load Balancer | Public API access |
| Secrets | AWS Secrets Manager | Database and Redis credentials |
| Monitoring | Amazon CloudWatch | Application logs |

### Job Processing Flow

1. Client submits a job through the API.
2. PostgreSQL persists the job.
3. Redis manages queue state and scheduling.
4. Workers claim and execute available jobs.
5. Job results and events are persisted in PostgreSQL.
6. Workers acknowledge completed jobs in Redis.
7. The reconciler repairs inconsistent queue state.

---

## 2. AWS Deployment

**AWS Region:** Asia Pacific (Sydney) — `ap-southeast-2`

### Deployed Infrastructure

| AWS Resource | Configuration |
|---|---|
| ECS Cluster | `relayd-cluster` |
| API Service | 1 Fargate task |
| Worker Service | 5 Fargate tasks |
| Reconciler Service | 1 Fargate task |
| RDS | PostgreSQL, db.t4g.micro |
| ElastiCache | Redis 7.1, cache.t4g.micro |
| Load Balancer | Internet-facing Application Load Balancer |
| Secrets Manager | Database and Redis credentials |
| CloudWatch | Separate log groups for all services |
| ECR | API, Worker and Reconciler images |

Each worker runs with a configured concurrency of 8.

### Deployment Screenshots

#### ECS Services

![ECS Cluster](screenshots/01-relayd-ecs-cluster.png)

#### Live API Documentation

![Swagger API](screenshots/02-relayd-swagger-api.png)

#### Health Check

![Health Check](screenshots/03-relayd-health-check.png)

#### Job Submission

![Job Submission](screenshots/04-relayd-job-submission-202.png)

#### Job Execution

![Job Succeeded](screenshots/05-relayd-job-succeeded.png)

#### System Statistics

![System Stats](screenshots/06-relayd-system-stats.png)

#### CloudWatch Logs

| API | Worker | Reconciler |
|---|---|---|
| ![API Logs](screenshots/07-relayd-cloudwatch-api-logs.png) | ![Worker Logs](screenshots/08-relayd-cloudwatch-worker-logs.png) | ![Reconciler Logs](screenshots/09-relayd-cloudwatch-reconciler-logs.png) |

#### Application Load Balancer

![ALB](screenshots/10-relayd-application-load-balancer.png)

---

## 3. Core Features

### Priority Queues

Redis sorted sets maintain job ordering based on priority and FIFO scheduling.

### Visibility Timeouts

Jobs claimed by workers remain invisible to other workers until acknowledged or their visibility lease expires.

### Worker Heartbeats

Workers periodically renew job leases while processing jobs.

### Fencing Tokens

Monotonically increasing lease tokens prevent stale workers from updating or acknowledging jobs after losing ownership.

### Retry and Backoff

Failed jobs are retried using exponential backoff with full jitter.

### Dead Letter Queue

Jobs that exhaust their retry attempts are moved to the DLQ and can be manually replayed.

### Idempotency

Unique idempotency keys prevent duplicate submissions. Result persistence uses a unique job result key to make duplicate executions harmless.

### Reconciliation

PostgreSQL acts as the durable source of truth. The reconciler restores missing queue entries in Redis.

---

## 4. REST API

| Method | Endpoint | Description |
|---|---|---|
| POST | `/jobs` | Submit a job |
| POST | `/jobs/batch` | Submit multiple jobs |
| GET | `/jobs/{id}` | Retrieve job status and events |
| GET | `/dlq` | Inspect dead jobs |
| POST | `/dlq/{id}/replay` | Replay a dead job |
| GET | `/stats` | Queue and database statistics |
| GET | `/healthz` | Health check |
| GET | `/metrics` | Prometheus metrics |

### Supported Job Handlers

- `noop`
- `sleep`
- `flaky`
- `always_fail`
- `fail_n_times`
- `poison`

---

## 5. Technology Stack

| Category | Technology |
|---|---|
| Language | Python 3.12 |
| API Framework | FastAPI |
| Queue | Redis |
| Atomic Operations | Redis Lua Scripts |
| Database | PostgreSQL |
| Containerization | Docker |
| Local Orchestration | Docker Compose |
| Cloud Compute | AWS ECS Fargate |
| Container Registry | Amazon ECR |
| Database Hosting | Amazon RDS |
| Cache Hosting | Amazon ElastiCache |
| Load Balancing | AWS ALB |
| Monitoring | Prometheus |
| Logging | AWS CloudWatch |
| Testing | Pytest |

---

## 6. Reliability and Failure Handling

| Failure Scenario | Recovery Mechanism |
|---|---|
| Worker crashes | Visibility timeout and job recovery |
| Worker becomes stale | Fencing token validation |
| Job execution fails | Retry with exponential backoff |
| Retry limit exhausted | Dead Letter Queue |
| Duplicate submission | Idempotency key |
| Redis queue inconsistency | PostgreSQL-backed reconciliation |
| Duplicate execution | Idempotent result persistence |

### Important Design Decisions

1. PostgreSQL is the durable source of truth.
2. Redis provides fast, rebuildable queue state.
3. Redis state transitions use atomic Lua scripts.
4. PostgreSQL state is committed before Redis acknowledgement.
5. At-least-once delivery is preferred over risking job loss.

---

## 7. Local Setup

### Prerequisites

- Python 3.12
- Docker Desktop
- Redis
- PostgreSQL

### Install Dependencies

```bash
git clone https://github.com/vikasmlv/relayd.git
cd relayd

python -m venv .venv
```

Activate the virtual environment:

Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

Install dependencies:

```bash
pip install -r requirements-dev.txt
```

Configure environment:

```powershell
Copy-Item .env.example .env
```

Start the local stack:

```bash
docker compose up -d --build --scale worker=5
```

Check services:

```bash
docker compose ps
```

Health check:

```bash
curl.exe http://localhost:8000/healthz
```

---

## 8. Testing

Run the test suite:

```bash
python -m pytest -q
```

### Verified Local Test Result

**32 passed in 33.83 seconds**

The test suite covers queue semantics, concurrency, API behavior, retries, DLQ, crash recovery, fencing and reconciliation.

### Verified End-to-End Scenarios

| Scenario | Result |
|---|---|
| API health check | PASS |
| Job submission | PASS |
| Job execution | PASS |
| Idempotent submission | PASS |
| Retry and backoff | PASS |
| DLQ transition | PASS |
| DLQ replay endpoint | PASS |
| PostgreSQL job persistence | PASS |
| AWS API accessibility | PASS |

**Note:** The AWS DLQ replay endpoint was verified. The replayed `always_fail` job became dead again as expected because its handler deliberately fails.

---

## 9. Prometheus Metrics

Relayd exposes metrics for queue and job processing observability.

Important metrics include:

- `relayd_queue_depth`
- `relayd_job_processing_seconds`
- `relayd_jobs_processed_total`
- `relayd_job_retries_total`
- `relayd_jobs_reaped_total`
- `relayd_lease_lost_total`
- `relayd_reconciled_total`

Example PromQL:

```promql
sum(rate(relayd_jobs_processed_total{outcome="succeeded"}[30s]))
```

---

## 10. Configuration

| Variable | Default | Purpose |
|---|---:|---|
| `VISIBILITY_TIMEOUT_MS` | 30000 | Job lease duration |
| `HEARTBEAT_INTERVAL_MS` | 10000 | Worker heartbeat interval |
| `MAX_JOB_RUNTIME_S` | 300 | Maximum job runtime |
| `BACKOFF_BASE_MS` | 1000 | Initial retry backoff |
| `BACKOFF_CAP_MS` | 60000 | Maximum retry backoff |
| `WORKER_CONCURRENCY` | 8 | Threads per worker |
| `DEQUEUE_BATCH` | 5 | Jobs per dequeue |
| `PREFETCH` | 16 | Local job buffer |
| `RECONCILE_INTERVAL_S` | 10 | Reconciler interval |
| `RECONCILE_GRACE_S` | 30 | Reconciliation grace period |
| `API_WORKERS` | 1 | API worker processes |

---

## 11. Project Structure

```text
relayd/
│
├── relayd/
│   ├── api.py
│   ├── worker.py
│   ├── reconciler.py
│   ├── queue.py
│   ├── db.py
│   ├── models.py
│   ├── handlers.py
│   ├── metrics.py
│   ├── backoff.py
│   └── lua/
│
├── tests/
├── loadtest/
├── chaos/
├── scripts/
├── docs/
├── screenshots/
│
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── requirements-dev.txt
├── .env.example
└── README.md
```

---

## 12. Known Limitations

- Redis currently uses a single node without automatic failover.
- Redis AOF `everysec` may lose recent writes during a crash; reconciliation helps restore missing queue entries from PostgreSQL.
- Prefetch can cause priority inversion and delay recovery.
- Python worker threads cannot be forcibly terminated safely.
- Idempotency keys are global and do not expire.
- Five ECS worker tasks provide distributed execution, but the current deployment is not a multi-region architecture.
- The public demo endpoint currently uses HTTP; HTTPS should be configured before production use.

---

## 13. Future Improvements

- Redis Sentinel or Cluster for high availability.
- HTTPS with AWS Certificate Manager.
- Autoscaling based on queue depth.
- Multi-region deployment.
- Distributed tracing.
- Automated AWS deployment using GitHub Actions.
- Larger-scale load and chaos testing.

---

## 14. Author

**Vikas**

GitHub: [github.com/vikasmlv](https://github.com/vikasmlv)

---

*Relayd is an engineering project demonstrating the design and implementation of distributed job scheduling, queue reliability, worker recovery and cloud deployment.*
