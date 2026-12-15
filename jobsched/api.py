"""Job Service + Job Search Service (behind the load balancer; gateway concerns live in auth.py).

Writes are asynchronous: the API validates, publishes a command to Kafka and answers 202. The Consumer Service
persists it. Until then GET answers from a short-lived Redis copy ("persisted": false), so clients can read their
own write. Reads come straight from PostgreSQL.
"""
from __future__ import annotations

import hashlib
import hmac
import logging
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response

from . import db, metrics
from .auth import Authenticator, Principal, make_dependencies
from .bus import Bus, Topics, ensure_topics
from .cache import Cache
from .config import Settings
from .events import build_run
from .models import RUN_STATES, TERMINAL, JobIn
from .priority import lane_for, tier_for
from .schedule import ScheduleError, iso, next_cron, run_id_for, utcnow, validate_cron
from .scheduling import trigger_run

log = logging.getLogger("jobsched.api")
JOB_NS = uuid.UUID("0b8a3f5e-5c1d-4f0e-8d57-3a4a9f6e2c11")


def job_view(row: dict, *, persisted: bool = True) -> dict:
    """API representation of a job row (works for DB rows and for pending Redis copies)."""
    return {
        "job_id": str(row["job_id"]), "name": row["name"], "description": row.get("description", ""), "tags": row.get("tags", []),
        "type": row["type"], "spec": row["spec"],
        "schedule": {"kind": row["schedule_kind"], "cron": row.get("cron_expr"), "run_at": row.get("run_at"), "timezone": row.get("timezone", "UTC")},
        "priority": row["priority"], "lane": lane_for(row["priority"]), "tier": tier_for(row["priority"]),
        "max_retries": row["max_retries"], "timeout_s": row["timeout_s"], "retry_backoff_s": row.get("retry_backoff_s"),
        "queue_timeout_s": row.get("queue_timeout_s"), "on_queue_timeout": row.get("on_queue_timeout"), "max_requeues": row.get("max_requeues"),
        "status": row["status"], "version": row["version"], "next_run_at": row.get("next_run_at"),
        "last_scheduled_at": row.get("last_scheduled_at"), "created_by": row.get("created_by"),
        "created_at": row.get("created_at"), "updated_at": row.get("updated_at"), "persisted": persisted,
    }


def run_view(row: dict) -> dict:
    out = {k: row[k] for k in ("run_id", "job_id", "scheduled_for", "trigger", "state", "attempt", "max_retries", "priority", "lane",
                               "executor_id", "k8s_namespace", "k8s_name", "cancel_requested", "requeue_count", "dead_lettered", "error", "reason",
                               "output", "not_before", "queued_at", "started_at", "finished_at")}
    out["retries_used"] = max(0, row["attempt"] - 1)
    out["run_id"], out["job_id"] = str(out["run_id"]), str(out["job_id"])
    return out


def create_app(s: Settings | None = None, *, pool=None, cache: Cache | None = None, bus: Bus | None = None) -> FastAPI:
    s = s or Settings.from_env()
    topics = Topics(s)
    pool = pool or db.make_pool(s, max_size=10)
    cache = cache or Cache(s)
    bus = bus or Bus(s)
    auth = Authenticator(s)
    reader, writer = make_dependencies(s, auth, cache)
    @asynccontextmanager
    async def lifespan(_app):
        ensure_topics(s, topics)
        yield

    app = FastAPI(title="jobsched", version="0.2.0", lifespan=lifespan, redoc_url=None,
                  docs_url="/docs" if s.api_docs else None, openapi_url="/openapi.json" if s.api_docs else None,
                  description="Submit, schedule, prioritise, search, cancel and inspect jobs.")
    tenants: dict[str, tuple[float, dict]] = {}

    def tenant_of(p: Principal) -> dict:
        hit = tenants.get(p.tenant)
        if hit and time.time() - hit[0] < s.tenant_cache_ttl_s:
            return hit[1]
        with pool.connection() as c:
            t = db.get_tenant(c, p.tenant)
        if t is None or not t["enabled"]:
            raise HTTPException(403, f"tenant {p.tenant!r} is not onboarded")
        tenants[p.tenant] = (time.time(), t)
        return t

    def publish(cmd: dict, key: str) -> None:
        try:
            bus.send(topics.state, key, cmd)
        except Exception as e:   # noqa: BLE001
            log.error("kafka publish failed: %s", e)
            raise HTTPException(503, "could not queue the request, please retry")

    def schedule_fields(body: JobIn, now: datetime) -> dict:
        sc = body.schedule
        try:
            if sc.kind == "cron":
                validate_cron(sc.cron, sc.timezone, min_interval_s=s.min_cron_interval_s, allow_seconds=s.allow_seconds_cron, now=now)
                nxt = next_cron(sc.cron, sc.timezone, now)
            else:
                nxt = now if sc.kind == "immediate" else sc.run_at
        except ScheduleError as e:
            raise HTTPException(422, str(e))
        return {"schedule_kind": sc.kind, "cron_expr": sc.cron, "timezone": sc.timezone,
                "run_at": iso(sc.run_at) if sc.run_at else None, "next_run_at": iso(nxt)}, nxt

    def job_command(body: JobIn, p: Principal, job_id: str, version: int, base_version: Optional[int], sched: dict, status: str) -> dict:
        return {"type": "job.upsert", "job_id": job_id, "tenant_id": p.tenant, "version": version, "base_version": base_version,
                "name": body.name, "description": body.description, "tags": body.tags, "job_type": body.type, "spec": body.spec,
                **sched, "status": status, "priority": body.priority, "max_retries": body.max_retries, "timeout_s": body.timeout_s,
                "retry_backoff_s": body.retry_backoff_s, "queue_timeout_s": body.queue_timeout_s, "on_queue_timeout": body.on_queue_timeout,
                "max_requeues": body.max_requeues, "search_text": body.search_text(), "actor": p.sub}

    def check_priority(body: JobIn, tenant: dict) -> None:
        if body.priority > tenant["max_priority"]:
            raise HTTPException(403, f"priority {body.priority} exceeds this tenant's maximum of {tenant['max_priority']}")

    def load_job(p: Principal, job_id: str) -> dict:
        try:
            uuid.UUID(job_id)
        except ValueError:
            raise HTTPException(404, "job not found")
        with pool.connection() as c:
            row = db.get_job(c, p.tenant, job_id)
        if row is None:
            pending = cache.pending_get(job_id)
            if pending and pending["tenant_id"] == p.tenant:
                raise HTTPException(409, "the job is still being created; retry in a moment")
            raise HTTPException(404, "job not found")
        return row

    # ---- jobs ---------------------------------------------------------------------------
    @app.post("/v1/jobs", status_code=202)
    def create_job(body: JobIn, p: Principal = Depends(writer), idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key")):
        tenant = tenant_of(p)
        check_priority(body, tenant)
        now = utcnow()
        sched, nxt = schedule_fields(body, now)
        job_id = str(uuid.uuid5(JOB_NS, f"{p.tenant}|{idempotency_key}")) if idempotency_key else str(uuid.uuid4())
        cmd = job_command(body, p, job_id, 1, None, sched, "ACTIVE")
        view = job_view({**cmd, "type": body.type, "status": "ACTIVE", "created_by": p.sub, "created_at": iso(now), "updated_at": iso(now),
                         "last_scheduled_at": None}, persisted=False)
        cache.pending_put(job_id, {"tenant_id": p.tenant, "job": view})
        publish(cmd, job_id)                                  # durable (acks=all) before we answer 202
        resp = {"job_id": job_id, "status": "ACCEPTED", "version": 1, "next_run_at": sched["next_run_at"]}
        if body.schedule.kind == "immediate":
            # fast path: start now instead of waiting for the next DB poll. Same scheduled time and run id as the
            # row the Watcher will find, so the Watcher's later pick-up is a no-op (guarded in Redis).
            run = build_run({"job_id": job_id, "tenant_id": p.tenant, "name": body.name, "type": body.type, "spec": body.spec,
                             "priority": body.priority, "max_retries": body.max_retries, "timeout_s": body.timeout_s,
                             "retry_backoff_s": body.retry_backoff_s}, tenant, nxt, trigger="schedule")
            cache.schedule_run(run, nxt.timestamp())
            resp["run_id"] = run["run_id"]
        metrics.JOBS_SUBMITTED.labels(p.tenant, body.type).inc()
        return resp

    @app.put("/v1/jobs/{job_id}", status_code=202)
    def edit_job(job_id: str, body: JobIn, p: Principal = Depends(writer), if_match: Optional[int] = Header(None, alias="If-Match")):
        tenant = tenant_of(p)
        check_priority(body, tenant)
        row = load_job(p, job_id)
        if if_match is not None and if_match != row["version"]:
            raise HTTPException(412, f"job is at version {row['version']}, not {if_match}")
        now = utcnow()
        sched, nxt = schedule_fields(body, now)
        same_schedule = (row["schedule_kind"], row["cron_expr"], row["timezone"], row["run_at"]) == (
            body.schedule.kind, body.schedule.cron, body.schedule.timezone, body.schedule.run_at)
        if same_schedule and row["next_run_at"] is not None:
            sched["next_run_at"] = iso(row["next_run_at"])
        status = row["status"] if row["status"] == "PAUSED" else "ACTIVE"
        cmd = job_command(body, p, job_id, row["version"] + 1, row["version"], sched, status)
        publish(cmd, job_id)
        return {"job_id": job_id, "status": "ACCEPTED", "version": row["version"] + 1, "next_run_at": sched["next_run_at"]}

    def set_status(p: Principal, job_id: str, status: str, resume: bool = False) -> dict:
        row = load_job(p, job_id)
        cmd = {"type": "job.status", "job_id": job_id, "tenant_id": p.tenant, "status": status}
        if resume:
            if row["status"] == "COMPLETED":
                raise HTTPException(409, "this job has nothing left to schedule; edit it to give it a new schedule")
            now = utcnow()
            if row["schedule_kind"] == "cron":
                cmd["next_run_at"] = iso(next_cron(row["cron_expr"], row["timezone"], now))
            elif row["next_run_at"] is None:
                cmd["next_run_at"] = iso(row["run_at"] or now)
        publish(cmd, job_id)
        return {"job_id": job_id, "status": "ACCEPTED", "job_status": status}

    @app.post("/v1/jobs/{job_id}/pause", status_code=202)
    def pause(job_id: str, p: Principal = Depends(writer)):
        return set_status(p, job_id, "PAUSED")

    @app.post("/v1/jobs/{job_id}/resume", status_code=202)
    def resume(job_id: str, p: Principal = Depends(writer)):
        return set_status(p, job_id, "ACTIVE", resume=True)

    @app.delete("/v1/jobs/{job_id}", status_code=202)
    def delete(job_id: str, p: Principal = Depends(writer)):
        return set_status(p, job_id, "DELETED")

    @app.get("/v1/jobs/{job_id}")
    def get_job(job_id: str, p: Principal = Depends(reader)):
        try:
            uuid.UUID(job_id)
        except ValueError:
            raise HTTPException(404, "job not found")
        with pool.connection() as c:
            row = db.get_job(c, p.tenant, job_id)
        if row is not None:
            return job_view(row)
        pending = cache.pending_get(job_id)
        if pending and pending["tenant_id"] == p.tenant:
            return pending["job"]
        raise HTTPException(404, "job not found")

    @app.get("/v1/jobs")
    def list_jobs(status: Optional[str] = None, limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0, le=10000), p: Principal = Depends(reader)):
        with pool.connection() as c:
            rows, total = db.search_jobs(c, p.tenant, q=None, status=status, limit=limit, offset=offset)
        return {"total": total, "items": [job_view(r) for r in rows]}

    @app.get("/v1/search/jobs")
    def search_jobs(q: Optional[str] = Query(None, max_length=200), status: Optional[str] = None, type: Optional[str] = None, tag: Optional[str] = None,
                    schedule: Optional[str] = None, priority_min: Optional[int] = Query(None, ge=1, le=101), priority_max: Optional[int] = Query(None, ge=1, le=101),
                    limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0, le=10000), p: Principal = Depends(reader)):
        """Full-text search over name, description, tags and type, with filters. Always scoped to the caller's tenant."""
        with pool.connection() as c:
            rows, total = db.search_jobs(c, p.tenant, q=q, status=status, type_=type, tag=tag, schedule_kind=schedule,
                                         priority_min=priority_min, priority_max=priority_max, limit=limit, offset=offset)
        return {"total": total, "offset": offset, "items": [{**job_view(r), "rank": r["rank"]} for r in rows]}

    # ---- triggers -----------------------------------------------------------------------
    @app.post("/v1/jobs/{job_id}/trigger", status_code=202)
    def trigger(job_id: str, p: Principal = Depends(writer), idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key")):
        load_job(p, job_id)
        with pool.connection() as c:
            run = trigger_run(c, cache, p.tenant, job_id, trigger="manual", key=idempotency_key)
        if run is None:
            raise HTTPException(404, "job not found")
        return {"run_id": run["run_id"], "status": "ACCEPTED"}

    def webhook_secret(job_id: str) -> str:
        return hmac.new(s.webhook_key.encode(), job_id.encode(), hashlib.sha256).hexdigest()

    @app.get("/v1/jobs/{job_id}/webhook")
    def webhook_info(job_id: str, p: Principal = Depends(writer)):
        load_job(p, job_id)
        return {"url": f"/v1/hooks/{job_id}", "secret": webhook_secret(job_id),
                "signature": "X-Jobsched-Signature: sha256=HMAC_SHA256(secret, f'{X-Jobsched-Timestamp}.{body}')"}

    @app.post("/v1/hooks/{job_id}", status_code=202)
    async def webhook(job_id: str, request: Request, x_jobsched_signature: str = Header(""), x_jobsched_timestamp: str = Header(""),
                      idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key")):
        """Unauthenticated by token; authenticated by an HMAC signature the job owner holds. Replays older than 5 minutes are refused."""
        raw = await request.body()
        try:
            uuid.UUID(job_id)
            ts = float(x_jobsched_timestamp)
        except ValueError:
            raise HTTPException(401, "bad signature headers")
        expected = "sha256=" + hmac.new(webhook_secret(job_id).encode(), f"{x_jobsched_timestamp}.".encode() + raw, hashlib.sha256).hexdigest()
        if abs(time.time() - ts) > 300 or not hmac.compare_digest(expected, x_jobsched_signature):
            raise HTTPException(401, "bad signature")
        with pool.connection() as c:
            job = db.get_job_any_tenant(c, job_id)
            run = trigger_run(c, cache, job["tenant_id"], job_id, trigger="webhook", key=idempotency_key) if job else None
        if run is None:
            raise HTTPException(404, "job not found")
        return {"run_id": run["run_id"], "status": "ACCEPTED"}

    # ---- runs ---------------------------------------------------------------------------
    @app.get("/v1/jobs/{job_id}/runs")
    def job_runs(job_id: str, state: Optional[str] = None, limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0, le=10000), p: Principal = Depends(reader)):
        if state and state not in RUN_STATES:
            raise HTTPException(422, f"state must be one of {RUN_STATES}")
        load_job(p, job_id)
        with pool.connection() as c:
            return {"items": [run_view(r) for r in db.list_runs(c, p.tenant, job_id=job_id, state=state, limit=limit, offset=offset)]}

    @app.get("/v1/runs")
    def runs(state: Optional[str] = None, dead: Optional[bool] = None, limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0, le=10000), p: Principal = Depends(reader)):
        """Dead-letter inspection: GET /v1/runs?dead=true"""
        if state and state not in RUN_STATES:
            raise HTTPException(422, f"state must be one of {RUN_STATES}")
        with pool.connection() as c:
            return {"items": [run_view(r) for r in db.list_runs(c, p.tenant, state=state, dead=dead, limit=limit, offset=offset)]}

    def find_run(p: Principal, run_id: str) -> dict:
        try:
            uuid.UUID(run_id)
        except ValueError:
            raise HTTPException(404, "run not found")
        with pool.connection() as c:
            row = db.get_run(c, p.tenant, run_id)
            if row is not None:
                return {**run_view(row), "timeline": [{**e, "attempt": e["attempt"]} for e in db.run_timeline(c, run_id)], "persisted": True}
        pending = cache.get_run_by(run_id, 1)                 # scheduled but not yet published/persisted
        if pending and pending["tenant_id"] == p.tenant:
            return {"run_id": run_id, "job_id": pending["job_id"], "state": "QUEUED", "attempt": 1, "persisted": False, "timeline": []}
        raise HTTPException(404, "run not found")

    @app.get("/v1/runs/{run_id}")
    def get_run(run_id: str, p: Principal = Depends(reader)):
        return find_run(p, run_id)

    @app.post("/v1/runs/{run_id}/cancel", status_code=202)
    def cancel_run(run_id: str, p: Principal = Depends(writer)):
        run = find_run(p, run_id)
        if run["state"] in TERMINAL:
            raise HTTPException(409, f"the run already finished ({run['state']})")
        publish({"type": "run.cancel", "run_id": run_id, "tenant_id": p.tenant, "actor": p.sub}, run["job_id"])
        return {"run_id": run_id, "status": "CANCEL_REQUESTED"}

    @app.post("/v1/jobs/{job_id}/cancel", status_code=202)
    def cancel_job_runs(job_id: str, p: Principal = Depends(writer)):
        """Cancel every active run of the job. Does not change the schedule (use pause for that)."""
        load_job(p, job_id)
        with pool.connection() as c:
            active = [r for r in db.list_runs(c, p.tenant, job_id=job_id, limit=100) if r["state"] not in TERMINAL]
        for r in active:
            publish({"type": "run.cancel", "run_id": str(r["run_id"]), "tenant_id": p.tenant, "actor": p.sub}, job_id)
        return {"job_id": job_id, "cancel_requested": [str(r["run_id"]) for r in active]}

    # ---- operations ---------------------------------------------------------------------
    @app.get("/healthz")
    def healthz():
        return {"ok": True}

    @app.get("/readyz")
    def readyz(response: Response):
        status = {}
        try:
            with pool.connection() as c:
                c.execute("SELECT 1")
            status["postgres"] = True
        except Exception:   # noqa: BLE001
            status["postgres"] = False
        try:
            status["redis"] = cache.ping()
        except Exception:   # noqa: BLE001
            status["redis"] = False
        if not all(status.values()):
            response.status_code = 503
        return status

    return app
