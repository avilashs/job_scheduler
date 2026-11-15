"""Shared by the Job Service, the Watcher and the trigger consumer: start a run of an existing job right now."""
from __future__ import annotations

import uuid

from . import db
from .cache import Cache
from .events import build_run
from .schedule import utcnow


def trigger_run(conn, cache: Cache, tenant_id: str, job_id: str, *, trigger: str, key: str | None = None) -> dict | None:
    """Queue one run of the job for immediate release (manual, webhook or event trigger).

    The run id is derived from (job, time, trigger, key): the same Idempotency-Key / event id always maps to the same
    run, so a client retry or a replayed Kafka event cannot start the job twice. None if the job does not exist.
    """
    job = db.get_job(conn, tenant_id, job_id)
    tenant = db.get_tenant(conn, tenant_id)
    if job is None or tenant is None or not tenant["enabled"]:
        return None
    now = utcnow()
    if key:
        # a key pins the run id to the key alone (not the time), so replays collapse even seconds apart
        run = build_run(job, tenant, job["created_at"], trigger=trigger, discriminator=f"{trigger}:{key}")
        run["scheduled_for"] = job["created_at"].isoformat(timespec="microseconds")
    else:
        run = build_run(job, tenant, now, trigger=trigger, discriminator=f"{trigger}:{uuid.uuid4()}")
    cache.schedule_run(run, now.timestamp())
    return run
