"""Postgres access (psycopg3, sync, pooled)."""
from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any, Sequence

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from .config import Settings

SCHEMA_PATH = Path(__file__).resolve().parent.parent / "db" / "init.sql"


def make_pool(settings: Settings, min_size: int = 1, max_size: int | None = None) -> ConnectionPool:
    pool = ConnectionPool(
        settings.database_url,
        min_size=min_size,
        max_size=max_size or settings.api_pool_size,
        kwargs={"row_factory": dict_row},
        open=False,
    )
    pool.open(wait=True, timeout=30)
    return pool


def init_schema(pool: ConnectionPool) -> None:
    sql = SCHEMA_PATH.read_text()
    with pool.connection() as conn:
        conn.execute("SELECT pg_advisory_xact_lock(727274)")  # serialize concurrent starters
        conn.execute(sql)


# --------------------------------------------------------------- producer
def insert_jobs(conn, jobs: Sequence[dict]) -> list[dict]:
    """Insert jobs in ONE statement; duplicates (same idempotency_key) are
    skipped by ON CONFLICT and resolved to the EXISTING job.

    Returns one dict per input, same order:
      {id, idempotency_key, status, created: bool}
    `created` is True only for the first occurrence that really inserted a row.
    """
    uniq: dict[str, dict] = {}
    for j in jobs:                      # first occurrence of a key in the batch wins
        uniq.setdefault(j["idempotency_key"], j)
    items = list(uniq.values())

    placeholders = ",".join(["(%s,%s,%s,%s,%s,%s,'queued',0)"] * len(items))
    params: list[Any] = []
    for j in items:
        params += [
            uuid.uuid4(), j["idempotency_key"], j["type"], j["priority"],
            Jsonb(j["payload"]), j["max_retries"],
        ]
    inserted = conn.execute(
        "INSERT INTO jobs (id, idempotency_key, type, priority, payload, max_retries, status, attempts) "
        f"VALUES {placeholders} ON CONFLICT (idempotency_key) DO NOTHING "
        "RETURNING id, idempotency_key, status",
        params,
    ).fetchall()
    created = {r["idempotency_key"]: r for r in inserted}

    if created:
        conn.execute(
            "INSERT INTO job_events (job_id, event, attempt) VALUES "
            + ",".join(["(%s,'enqueued',0)"] * len(created)),
            [r["id"] for r in created.values()],
        )

    missing = [k for k in uniq if k not in created]
    existing: dict[str, dict] = {}
    if missing:
        rows = conn.execute(
            "SELECT id, idempotency_key, status FROM jobs WHERE idempotency_key = ANY(%s)",
            (missing,),
        ).fetchall()
        existing = {r["idempotency_key"]: r for r in rows}

    out, seen = [], set()
    for j in jobs:
        k = j["idempotency_key"]
        row = created.get(k) or existing[k]
        out.append({
            "id": str(row["id"]),
            "idempotency_key": k,
            "status": row["status"],
            "created": k in created and k not in seen,
        })
        seen.add(k)
    return out


# ---------------------------------------------------------------- reads
def get_job(conn, job_id: str) -> dict | None:
    return conn.execute("SELECT * FROM jobs WHERE id = %s", (job_id,)).fetchone()


def get_events(conn, job_id: str, limit: int = 200) -> list[dict]:
    return conn.execute(
        "SELECT event, attempt, detail, created_at FROM job_events WHERE job_id=%s ORDER BY id LIMIT %s",
        (job_id, limit),
    ).fetchall()


def list_dead(conn, limit: int, offset: int) -> tuple[int, list[dict]]:
    total = conn.execute("SELECT count(*) AS n FROM jobs WHERE status='dead'").fetchone()["n"]
    rows = conn.execute(
        "SELECT id, idempotency_key, type, priority, attempts, max_retries, last_error, updated_at "
        "FROM jobs WHERE status='dead' ORDER BY updated_at DESC LIMIT %s OFFSET %s",
        (limit, offset),
    ).fetchall()
    return total, rows


def replay_dead(conn, job_id: str) -> dict | None:
    """dead -> queued (attempts reset). Returns job spec for re-enqueue, or None."""
    row = conn.execute(
        "UPDATE jobs SET status='queued', attempts=0, last_error=NULL, updated_at=now() "
        "WHERE id=%s AND status='dead' RETURNING id, type, priority, payload, max_retries",
        (job_id,),
    ).fetchone()
    if row:
        conn.execute("INSERT INTO job_events (job_id, event, attempt) VALUES (%s,'replayed',0)", (job_id,))
    return row


def status_counts(conn, key_prefix: str | None = None) -> dict[str, int]:
    if key_prefix:
        rows = conn.execute(
            "SELECT status, count(*) AS n FROM jobs WHERE starts_with(idempotency_key, %s) GROUP BY status",
            (key_prefix,),
        ).fetchall()
    else:
        rows = conn.execute("SELECT status, count(*) AS n FROM jobs GROUP BY status").fetchall()
    return {r["status"]: r["n"] for r in rows}


def evidence_counts(conn, key_prefix: str) -> dict[str, int]:
    """Numbers used by the chaos test to prove zero loss / count duplicates."""
    row = conn.execute(
        """
        SELECT
          (SELECT count(*) FROM job_results r JOIN jobs j ON j.id = r.job_id
             WHERE starts_with(j.idempotency_key, %(p)s)) AS results_rows,
          (SELECT count(*) FROM job_events e JOIN jobs j ON j.id = e.job_id
             WHERE e.event='succeeded' AND starts_with(j.idempotency_key, %(p)s)) AS succeeded_events,
          (SELECT count(*) FROM job_events e JOIN jobs j ON j.id = e.job_id
             WHERE e.event='visibility_timeout' AND starts_with(j.idempotency_key, %(p)s)) AS visibility_timeouts,
          (SELECT count(*) FROM job_events e JOIN jobs j ON j.id = e.job_id
             WHERE e.event='reconciled' AND starts_with(j.idempotency_key, %(p)s)) AS reconciled
        """,
        {"p": key_prefix},
    ).fetchone()
    return dict(row)
