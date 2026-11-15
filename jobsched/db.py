"""PostgreSQL access. Reads live here; every write is in consumer.py (the Consumer Service)."""
from __future__ import annotations

from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from .config import Settings

JOB_COLS = ("job_id, tenant_id, name, description, tags, type, spec, schedule_kind, cron_expr, timezone, run_at, "
            "next_run_at, priority, max_retries, timeout_s, retry_backoff_s, queue_timeout_s, on_queue_timeout, max_requeues, status, version, created_by, created_at, "
            "updated_at, last_scheduled_at")
RUN_COLS = ("run_id, job_id, tenant_id, scheduled_for, trigger, state, attempt, max_retries, priority, lane, executor_id, "
            "k8s_namespace, k8s_name, cancel_requested, requeue_count, dead_lettered, error, reason, output, not_before, created_at, "
            "queued_at, started_at, finished_at, updated_at")


def make_pool(s: Settings, *, autocommit: bool = True, min_size: int = 1, max_size: int = 8) -> ConnectionPool:
    pool = ConnectionPool(s.database_url, min_size=min_size, max_size=max_size, open=False,
                          kwargs={"row_factory": dict_row, "autocommit": autocommit})
    pool.open(wait=True, timeout=30)
    return pool


def migrate(s: Settings) -> None:
    sql = (Path(__file__).resolve().parent.parent / "schema" / "jobs.sql").read_text()
    with psycopg.connect(s.database_url, autocommit=True) as conn:
        conn.execute(sql)


# ---- reads ---------------------------------------------------------------------------------
def get_tenant(conn, tenant_id: str) -> dict | None:
    return conn.execute("SELECT tenant_id, namespace, max_priority, enabled FROM tenants WHERE tenant_id = %s",
                        (tenant_id,)).fetchone()


def get_job(conn, tenant_id: str, job_id: str) -> dict | None:
    return conn.execute(f"SELECT {JOB_COLS} FROM jobs WHERE tenant_id = %s AND job_id = %s AND status <> 'DELETED'",
                        (tenant_id, job_id)).fetchone()


def get_job_any_tenant(conn, job_id: str) -> dict | None:
    return conn.execute(f"SELECT {JOB_COLS} FROM jobs WHERE job_id = %s AND status <> 'DELETED'", (job_id,)).fetchone()


def get_run(conn, tenant_id: str, run_id: str) -> dict | None:
    return conn.execute(f"SELECT {RUN_COLS} FROM job_runs WHERE tenant_id = %s AND run_id = %s", (tenant_id, run_id)).fetchone()


def list_runs(conn, tenant_id: str, *, job_id=None, state=None, dead=None, limit=50, offset=0) -> list[dict]:
    where, args = ["tenant_id = %s"], [tenant_id]
    if job_id:
        where.append("job_id = %s"); args.append(job_id)
    if state:
        where.append("state = %s"); args.append(state)
    if dead is not None:
        where.append("dead_lettered = %s"); args.append(dead)
    args += [limit, offset]
    return conn.execute(f"SELECT {RUN_COLS} FROM job_runs WHERE {' AND '.join(where)} "
                        "ORDER BY scheduled_for DESC, run_id LIMIT %s OFFSET %s", args).fetchall()


def run_timeline(conn, run_id: str) -> list[dict]:
    return conn.execute("SELECT attempt, state, at, reason, executor_id, detail FROM run_events "
                        "WHERE run_id = %s ORDER BY attempt, at", (run_id,)).fetchall()


def due_jobs(conn, horizon_ts_sql_interval_s: float, limit: int) -> list[dict]:
    """ACTIVE jobs whose next_run_at is within the look-ahead window (overdue ones included)."""
    cols = ", ".join("j." + c.strip() for c in JOB_COLS.split(","))      # qualified: tenants has created_at too
    return conn.execute(
        f"SELECT {cols}, t.namespace FROM jobs j JOIN tenants t USING (tenant_id) "
        "WHERE j.status = 'ACTIVE' AND j.next_run_at IS NOT NULL AND t.enabled "
        "AND j.next_run_at <= now() + make_interval(secs => %s) ORDER BY j.next_run_at LIMIT %s",
        (horizon_ts_sql_interval_s, limit)).fetchall()


def runs_of_executors_not_in(conn, live_ids: list[str]) -> list[dict]:
    """In-flight runs whose executor has no live heartbeat (dead, or never reported one)."""
    return conn.execute(
        "SELECT run_id, attempt, executor_id, state FROM job_runs "
        "WHERE state = 'RUNNING' AND executor_id IS NOT NULL AND NOT (executor_id = ANY(%s)) "
        "AND updated_at < now() - interval '3 seconds'", (live_ids,)).fetchall()


def search_jobs(conn, tenant_id: str, *, q: str | None, status=None, type_=None, tag=None, priority_min=None,
                priority_max=None, schedule_kind=None, limit=20, offset=0) -> tuple[list[dict], int]:
    where, args = ["tenant_id = %(t)s", "status <> 'DELETED'"], {"t": tenant_id}
    rank = "0::float4"
    if q:
        where.append("(to_tsvector('simple', search_text) @@ websearch_to_tsquery('simple', %(q)s) "
                     "OR lower(name) LIKE lower(%(like)s))")
        args["q"], args["like"] = q, q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        rank = "ts_rank(to_tsvector('simple', search_text), websearch_to_tsquery('simple', %(q)s))"
    for col, val in (("status", status), ("type", type_), ("schedule_kind", schedule_kind)):
        if val:
            where.append(f"{col} = %({col})s"); args[col] = val
    if tag:
        where.append("%(tag)s = ANY(tags)"); args["tag"] = tag
    if priority_min is not None:
        where.append("priority >= %(pmin)s"); args["pmin"] = priority_min
    if priority_max is not None:
        where.append("priority <= %(pmax)s"); args["pmax"] = priority_max
    w = " AND ".join(where)
    total = conn.execute(f"SELECT count(*) AS n FROM jobs WHERE {w}", args).fetchone()["n"]
    args.update(limit=limit, offset=offset)
    rows = conn.execute(f"SELECT {JOB_COLS}, {rank} AS rank FROM jobs WHERE {w} "
                        "ORDER BY rank DESC, created_at DESC, job_id LIMIT %(limit)s OFFSET %(offset)s", args).fetchall()
    return rows, total


def _qualified_job_cols() -> str:
    return ", ".join("j." + c.strip() for c in JOB_COLS.split(","))


def lost_scheduled_runs(conn, grace_s: float, limit: int) -> list[dict]:
    """Jobs whose latest scheduled run (last_scheduled_at) has no run row long after its time: it was queued in Redis and
    Redis lost it. Only the most recent tick within a day is recovered (missed ticks coalesce, as everywhere else)."""
    return conn.execute(
        f"SELECT {_qualified_job_cols()}, t.namespace FROM jobs j JOIN tenants t USING (tenant_id) "
        "WHERE j.last_scheduled_at IS NOT NULL AND t.enabled AND j.status IN ('ACTIVE', 'COMPLETED') "
        "AND j.last_scheduled_at < now() - make_interval(secs => %s) AND j.last_scheduled_at > now() - interval '1 day' "
        "AND NOT EXISTS (SELECT 1 FROM job_runs r WHERE r.job_id = j.job_id AND r.scheduled_for = j.last_scheduled_at AND r.trigger = 'schedule') "
        "LIMIT %s", (grace_s, limit)).fetchall()


def lost_retries(conn, grace_s: float, limit: int) -> list[dict]:
    """Runs still RETRYING long after their backoff ended: the next attempt was held in Redis and Redis lost it."""
    return conn.execute(
        f"SELECT r.run_id AS run_id, r.attempt AS run_attempt, r.scheduled_for AS run_scheduled_for, r.trigger AS run_trigger, "
        f"{_qualified_job_cols()}, t.namespace FROM job_runs r JOIN jobs j ON j.job_id = r.job_id JOIN tenants t ON t.tenant_id = j.tenant_id "
        "WHERE r.state = 'RETRYING' AND NOT r.cancel_requested AND r.not_before < now() - make_interval(secs => %s) LIMIT %s",
        (grace_s, limit)).fetchall()


def stale_queued(conn, default_timeout_s: float, limit: int) -> list[dict]:
    """QUEUED runs that have waited longer than their job's queue timeout (or the platform default). 0 disables it."""
    return conn.execute(
        f"SELECT r.run_id AS run_id, r.attempt AS run_attempt, r.scheduled_for AS run_scheduled_for, r.trigger AS run_trigger, "
        f"r.queued_at AS run_queued_at, r.requeue_count AS run_requeues, {_qualified_job_cols()}, t.namespace "
        "FROM job_runs r JOIN jobs j ON j.job_id = r.job_id JOIN tenants t ON t.tenant_id = j.tenant_id "
        "WHERE r.state = 'QUEUED' AND NOT r.cancel_requested AND r.queued_at IS NOT NULL "
        "AND COALESCE(j.queue_timeout_s, %(d)s) > 0 "
        "AND r.queued_at < now() - make_interval(secs => COALESCE(j.queue_timeout_s, %(d)s)) "
        "ORDER BY r.queued_at LIMIT %(l)s", {"d": default_timeout_s, "l": limit}).fetchall()
