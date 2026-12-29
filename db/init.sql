-- Postgres = durable source of truth. Redis = fast transient queue state.
CREATE TABLE IF NOT EXISTS jobs (
  id              UUID PRIMARY KEY,
  idempotency_key TEXT NOT NULL UNIQUE,          -- submit-side dedup
  type            TEXT NOT NULL DEFAULT 'noop',
  priority        SMALLINT NOT NULL CHECK (priority BETWEEN 0 AND 9),
  payload         JSONB NOT NULL,
  status          TEXT NOT NULL CHECK (status IN
                    ('queued','running','retrying','succeeded','dead')),
  attempts        INT NOT NULL DEFAULT 0,
  max_retries     INT NOT NULL CHECK (max_retries >= 0),
  last_error      TEXT,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- reconciler scans non-terminal rows by age; dlq listing scans status='dead'
CREATE INDEX IF NOT EXISTS idx_jobs_status_updated ON jobs (status, updated_at);

-- append-only history (audit + debugging + chaos-test evidence)
CREATE TABLE IF NOT EXISTS job_events (
  id         BIGSERIAL PRIMARY KEY,
  job_id     UUID NOT NULL REFERENCES jobs(id),
  event      TEXT NOT NULL,   -- enqueued|started|retry|succeeded|dead|visibility_timeout|replayed|reconciled
  attempt    INT,
  detail     TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_job_events_job ON job_events (job_id, id);

-- Idempotent consumer: the job's business effect is recorded here, exactly
-- once per job, even if the job is delivered several times.
CREATE TABLE IF NOT EXISTS job_results (
  job_id     UUID PRIMARY KEY REFERENCES jobs(id),
  result     JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
