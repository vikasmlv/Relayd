"""Prometheus metrics.

Queue depth gauges are computed from Redis at scrape time (a custom
collector), so they are always globally correct no matter which process
serves /metrics.
"""
from __future__ import annotations

from prometheus_client import REGISTRY, Counter, Gauge, Histogram
from prometheus_client.core import GaugeMetricFamily

# ---- API
JOBS_SUBMITTED = Counter(
    "relayd_jobs_submitted_total", "Jobs accepted by the API", ["result"]  # created|duplicate
)
ENQUEUE_PENDING = Counter(
    "relayd_enqueue_deferred_total", "Jobs stored in Postgres but not enqueued (Redis down)"
)

# ---- Worker
JOBS_PROCESSED = Counter(
    "relayd_jobs_processed_total", "Job executions finished", ["type", "outcome"]  # succeeded|retry|dead
)
JOB_RETRIES = Counter("relayd_job_retries_total", "Jobs scheduled for retry", ["type"])
PROCESSING_SECONDS = Histogram(
    "relayd_job_processing_seconds", "Handler execution time", ["type"],
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60),
)
JOBS_REAPED = Counter(
    "relayd_jobs_reaped_total", "Jobs recovered by visibility timeout", ["outcome"]  # requeued|dead
)
LEASE_LOST = Counter("relayd_lease_lost_total", "Heartbeat/ack rejected: lease no longer ours")
HEARTBEAT_ERRORS = Counter("relayd_heartbeat_errors_total", "Heartbeat calls that failed")
WRITER_ERRORS = Counter("relayd_state_writer_errors_total", "Postgres/Redis finalize batch failures", ["stage"])
WRITER_BATCH = Histogram(
    "relayd_state_writer_batch_size", "Ops per Postgres flush",
    buckets=(1, 2, 5, 10, 25, 50, 100, 250, 500),
)
ACTIVE_JOBS = Gauge("relayd_worker_active_jobs", "Jobs leased by this worker and not yet finalized")

# ---- Reconciler
RECONCILED = Counter("relayd_reconciled_total", "Jobs re-enqueued from Postgres by the reconciler")


class QueueDepthCollector:
    def __init__(self, queue) -> None:
        self.queue = queue

    def collect(self):
        g = GaugeMetricFamily("relayd_queue_depth", "Jobs per Redis structure", labels=["queue"])
        try:
            for name, n in self.queue.depths().items():
                g.add_metric([name], n)
        except Exception:  # Redis down: emit nothing rather than lie
            return
        yield g


def register_depth_collector(queue) -> None:
    REGISTRY.register(QueueDepthCollector(queue))
