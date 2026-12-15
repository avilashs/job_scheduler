"""Builders for the messages that travel on the Kafka topics. All of them are plain JSON."""
from __future__ import annotations

from datetime import datetime

from .priority import lane_for, tier_for
from .schedule import iso, k8s_name, run_id_for, utcnow


def build_run(job: dict, tenant: dict, scheduled_for: datetime, *, attempt: int = 1, trigger: str = "schedule",
              discriminator: str = "") -> dict:
    """The run message: everything an executor needs, so it never has to read the job database."""
    job_id = str(job["job_id"])
    return {
        "run_id": run_id_for(job_id, scheduled_for, discriminator),
        "job_id": job_id,
        "tenant_id": job["tenant_id"],
        "namespace": tenant["namespace"],
        "name": job["name"],
        "type": job["type"],
        "spec": job["spec"],
        "priority": job["priority"],
        "lane": lane_for(job["priority"]),
        "tier": tier_for(job["priority"]),
        "attempt": attempt,
        "max_retries": job["max_retries"],
        "timeout_s": job["timeout_s"],
        "retry_backoff_s": job.get("retry_backoff_s"),
        "scheduled_for": iso(scheduled_for),
        "trigger": trigger,
        "created_at": iso(utcnow()),
    }


def run_event(run: dict, state: str, **extra) -> dict:
    """A state-change command for the Consumer Service (the only writer of the job database)."""
    ev = {
        "type": "run.event", "run_id": run["run_id"], "job_id": run["job_id"], "tenant_id": run["tenant_id"],
        "scheduled_for": run["scheduled_for"], "trigger": run.get("trigger", "schedule"), "state": state,
        "attempt": run["attempt"], "max_retries": run["max_retries"], "priority": run["priority"],
        "lane": run["lane"], "ts": iso(utcnow()),
    }
    ev.update({k: v for k, v in extra.items() if v is not None})
    return ev


def k8s_ref(run: dict) -> tuple[str, str]:
    return run["namespace"], k8s_name(run["run_id"], run["attempt"])
