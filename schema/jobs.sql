-- Job store for the dispatch pipeline (PostgreSQL 15+). Idempotent: safe to re-run.
--
-- Write path: ONLY the Consumer Service writes these tables (it applies commands from the Kafka topic
-- <prefix>.state). Every other component reads. Enforce that with roles at provisioning time, e.g.:
--   CREATE ROLE jobsched_writer LOGIN;  GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO jobsched_writer;
--   CREATE ROLE jobsched_reader LOGIN;  GRANT SELECT ON ALL TABLES IN SCHEMA public TO jobsched_reader;
-- and give jobsched_writer's DSN to the consumer only.

CREATE TABLE IF NOT EXISTS tenants (
  tenant_id    text PRIMARY KEY CHECK (tenant_id ~ '^[a-z0-9]([-a-z0-9]{0,28}[a-z0-9])?$'),
  namespace    text NOT NULL UNIQUE,                 -- the tenant's Kubernetes namespace
  max_priority int  NOT NULL DEFAULT 100 CHECK (max_priority BETWEEN 1 AND 101),
  enabled      boolean NOT NULL DEFAULT true,
  created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS jobs (
  job_id            uuid PRIMARY KEY,
  tenant_id         text NOT NULL REFERENCES tenants,
  name              text NOT NULL,
  description       text NOT NULL DEFAULT '',
  tags              text[] NOT NULL DEFAULT '{}',
  type              text NOT NULL CHECK (type IN ('script', 'container', 'spark')),
  spec              jsonb NOT NULL,
  schedule_kind     text NOT NULL CHECK (schedule_kind IN ('immediate', 'once', 'cron')),
  cron_expr         text,
  timezone          text NOT NULL DEFAULT 'UTC',
  run_at            timestamptz,
  next_run_at       timestamptz,                     -- what the Watcher polls for; NULL = nothing left to schedule
  priority          int  NOT NULL CHECK (priority BETWEEN 1 AND 101),
  max_retries       int  NOT NULL CHECK (max_retries BETWEEN 0 AND 10),
  timeout_s         int  NOT NULL CHECK (timeout_s BETWEEN 1 AND 86400),
  retry_backoff_s   int,
  queue_timeout_s   int CHECK (queue_timeout_s BETWEEN 0 AND 604800),   -- NULL = platform default, 0 = never time out
  on_queue_timeout  text CHECK (on_queue_timeout IN ('requeue', 'expire')),  -- NULL = platform default
  max_requeues      int CHECK (max_requeues BETWEEN 0 AND 10),
  status            text NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'PAUSED', 'COMPLETED', 'DELETED')),
  version           int  NOT NULL DEFAULT 1,         -- optimistic concurrency for edits
  created_by        text NOT NULL,
  created_at        timestamptz NOT NULL DEFAULT now(),
  updated_at        timestamptz NOT NULL DEFAULT now(),
  last_scheduled_at timestamptz,
  search_text       text NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS jobs_due     ON jobs (next_run_at) WHERE status = 'ACTIVE' AND next_run_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS jobs_tenant  ON jobs (tenant_id, status, created_at DESC);
CREATE INDEX IF NOT EXISTS jobs_fts     ON jobs USING gin (to_tsvector('simple', search_text));
CREATE INDEX IF NOT EXISTS jobs_name    ON jobs (tenant_id, lower(name) text_pattern_ops);

-- State ranks make events order-independent: an event is applied only if (attempt, rank) moves forward.
CREATE OR REPLACE FUNCTION run_state_rank(s text) RETURNS int LANGUAGE sql IMMUTABLE AS
$$ SELECT CASE s WHEN 'QUEUED' THEN 1 WHEN 'RUNNING' THEN 2 WHEN 'RETRYING' THEN 3 ELSE 9 END $$;

CREATE TABLE IF NOT EXISTS job_runs (
  run_id           uuid PRIMARY KEY,                 -- uuid5(job_id, scheduled_for): duplicate triggers collapse here
  job_id           uuid NOT NULL REFERENCES jobs,
  tenant_id        text NOT NULL,
  scheduled_for    timestamptz NOT NULL,
  trigger          text NOT NULL DEFAULT 'schedule', -- schedule | manual | webhook | event
  state            text NOT NULL,   -- QUEUED | RUNNING | RETRYING | SUCCESS | FAILED | CANCELLED | EXPIRED (constraint below)
  attempt          int  NOT NULL DEFAULT 1,          -- retries used = attempt - 1
  max_retries      int,
  priority         int  NOT NULL,
  lane             text,
  executor_id      text,
  k8s_namespace    text,
  k8s_name         text,
  cancel_requested boolean NOT NULL DEFAULT false,
  requeue_count    int NOT NULL DEFAULT 0,           -- times the queue sweeper moved this run back to scheduled
  dead_lettered    boolean NOT NULL DEFAULT false,
  error            text,
  reason           text,
  output           jsonb,
  not_before       timestamptz,                      -- when a RETRYING run will be queued again
  owned_since      timestamptz,                      -- event time of the RUNNING report that set executor_id (ownership fencing)
  created_at       timestamptz NOT NULL DEFAULT now(),
  queued_at        timestamptz,
  started_at       timestamptz,
  finished_at      timestamptz,
  updated_at       timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE job_runs ADD COLUMN IF NOT EXISTS owned_since timestamptz;
ALTER TABLE job_runs ADD COLUMN IF NOT EXISTS requeue_count int NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS queue_timeout_s int CHECK (queue_timeout_s BETWEEN 0 AND 604800);
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS on_queue_timeout text CHECK (on_queue_timeout IN ('requeue', 'expire'));
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS max_requeues int CHECK (max_requeues BETWEEN 0 AND 10);
DO $$ BEGIN
  ALTER TABLE job_runs DROP CONSTRAINT IF EXISTS job_runs_state_check;
  ALTER TABLE job_runs ADD CONSTRAINT job_runs_state_check
    CHECK (state IN ('QUEUED', 'RUNNING', 'RETRYING', 'SUCCESS', 'FAILED', 'CANCELLED', 'EXPIRED'));
END $$;
CREATE INDEX IF NOT EXISTS job_runs_queued ON job_runs (queued_at) WHERE state = 'QUEUED';
CREATE INDEX IF NOT EXISTS job_runs_job      ON job_runs (job_id, scheduled_for DESC);
CREATE INDEX IF NOT EXISTS job_runs_tenant   ON job_runs (tenant_id, state, created_at DESC);
CREATE INDEX IF NOT EXISTS job_runs_running  ON job_runs (executor_id) WHERE state IN ('QUEUED', 'RUNNING');
CREATE INDEX IF NOT EXISTS job_runs_dead     ON job_runs (tenant_id, finished_at DESC) WHERE dead_lettered;

-- Append-only timeline of every state a run went through (the "granular job states" history).
CREATE TABLE IF NOT EXISTS run_events (
  run_id      uuid NOT NULL,
  attempt     int  NOT NULL,
  state       text NOT NULL,
  at          timestamptz NOT NULL DEFAULT now(),
  reason      text,
  executor_id text,
  detail      text,
  PRIMARY KEY (run_id, attempt, state)
);
