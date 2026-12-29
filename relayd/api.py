"""Producer / admin REST API (FastAPI)."""
from __future__ import annotations

import logging
import uuid
from contextlib import asynccontextmanager

import redis
from fastapi import FastAPI, HTTPException, Query, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from . import db
from . import metrics as m
from .config import Settings
from .logging_setup import setup_logging
from .models import BatchIn, JobIn, SubmitResponse, SubmitResult
from .queue import RelaydQueue
from .redis_client import make_redis

log = logging.getLogger("relayd.api")


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    setup_logging(settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        pool = db.make_pool(settings, 1, settings.api_pool_size)
        db.init_schema(pool)
        rq = RelaydQueue(make_redis(settings), settings.key_prefix, settings.visibility_timeout_ms)
        app.state.pool, app.state.rq = pool, rq
        try:
            m.register_depth_collector(rq)
        except ValueError:
            pass  # already registered (tests create several apps)
        yield
        pool.close()

    app = FastAPI(title="Relayd", version="1.0.0", lifespan=lifespan)

    # ------------------------------------------------------------ submit
    def _submit(specs: list[dict]) -> SubmitResponse:
        pool, rq = app.state.pool, app.state.rq
        with pool.connection() as conn:                 # (1) durable first
            rows = db.insert_jobs(conn, specs)
        to_enqueue = []
        for spec, row in zip(specs, rows):
            if row["created"]:
                to_enqueue.append({
                    "job_id": row["id"], "priority": spec["priority"],
                    "max_retries": spec["max_retries"], "payload": spec["payload"],
                    "job_type": spec["type"], "attempts": 0,
                })
        pending = False
        try:                                            # (2) then queue
            rq.enqueue_many(to_enqueue)
        except redis.RedisError:
            # Job is safe in Postgres; the reconciler will enqueue it.
            pending = True
            m.ENQUEUE_PENDING.inc(len(to_enqueue))
            log.exception("redis enqueue failed; deferred to reconciler", extra={"jobs": len(to_enqueue)})
        for row in rows:
            m.JOBS_SUBMITTED.labels("created" if row["created"] else "duplicate").inc()
        return SubmitResponse(
            results=[SubmitResult(job_id=r["id"], idempotency_key=r["idempotency_key"],
                                  status=r["status"], deduplicated=not r["created"]) for r in rows],
            enqueue_pending=pending,
        )

    @app.post("/jobs", response_model=SubmitResult, status_code=202)
    def submit_job(job: JobIn, response: Response):
        res = _submit([job.model_dump()])
        r = res.results[0]
        if r.deduplicated:
            response.status_code = 200      # already existed: not newly accepted
        return r

    @app.post("/jobs/batch", response_model=SubmitResponse, status_code=202)
    def submit_batch(batch: BatchIn):
        return _submit([j.model_dump() for j in batch.jobs])

    # -------------------------------------------------------------- read
    @app.get("/jobs/{job_id}")
    def get_job(job_id: uuid.UUID):
        with app.state.pool.connection() as conn:
            job = db.get_job(conn, str(job_id))
            if not job:
                raise HTTPException(404, "job not found")
            job["id"] = str(job["id"])
            return {"job": job, "events": db.get_events(conn, str(job_id))}

    # --------------------------------------------------------------- DLQ
    @app.get("/dlq")
    def list_dlq(limit: int = Query(50, ge=1, le=500), offset: int = Query(0, ge=0)):
        with app.state.pool.connection() as conn:
            total, rows = db.list_dead(conn, limit, offset)
        for r in rows:
            r["id"] = str(r["id"])
        return {"total": total, "jobs": rows}

    @app.post("/dlq/{job_id}/replay", status_code=202)
    def replay(job_id: uuid.UUID):
        rq: RelaydQueue = app.state.rq
        with app.state.pool.connection() as conn:
            spec = db.replay_dead(conn, str(job_id))
        if spec is None:
            raise HTTPException(409, "job is not in dead state (or does not exist)")
        try:
            rq.dlq_remove(str(job_id))
            rq.enqueue(str(job_id), priority=spec["priority"], max_retries=spec["max_retries"],
                       payload=spec["payload"], attempts=0, job_type=spec["type"])
        except redis.RedisError:
            log.exception("replay: redis unavailable; reconciler will enqueue")
            return {"job_id": str(job_id), "status": "queued", "enqueue_pending": True}
        return {"job_id": str(job_id), "status": "queued", "enqueue_pending": False}

    # ------------------------------------------------------ ops / metrics
    @app.get("/stats")
    def stats(key_prefix: str | None = Query(None, description="restrict PG counts to keys with this prefix")):
        with app.state.pool.connection() as conn:
            body = {"postgres": db.status_counts(conn, key_prefix)}
            if key_prefix:
                body["evidence"] = db.evidence_counts(conn, key_prefix)
        try:
            body["redis"] = app.state.rq.depths()
        except redis.RedisError:
            body["redis"] = None
        return body

    @app.get("/healthz")
    def healthz():
        with app.state.pool.connection() as conn:
            conn.execute("SELECT 1")
        app.state.rq.r.ping()
        return {"status": "ok"}

    @app.get("/metrics")
    def metrics_endpoint():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


def app_factory() -> FastAPI:   # uvicorn --factory relayd.api:app_factory
    return create_app()
