"""The dispatch engine end to end: Consumer Service + Watcher + Executor against real Kafka, Redis, Postgres and a
real Kubernetes API server (real Job controller, quotas and admission policies; only the kubelet is simulated)."""
import json
import time
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from jobsched.executor import Executor

from conftest import drain, job_cmd, kubectl, wait_for


def test_immediate_job_runs_to_success_and_returns_its_output(engine):
    engine.start()
    jid = engine.submit(job_cmd("hello", out=json.dumps({"rows": 42})))
    r = engine.wait_state(jid, "SUCCESS")
    assert r["output"] == {"rows": 42} and r["attempt"] == 1 and r["error"] is None
    assert r["executor_id"] == "ex-a" and r["k8s_namespace"] == "tenant-acme" and r["k8s_name"].startswith("js-")
    with engine.pool.connection() as c:
        states = [e["state"] for e in c.execute("SELECT state FROM run_events WHERE run_id=%s ORDER BY at", (r["run_id"],)).fetchall()]
        job = c.execute("SELECT status, next_run_at FROM jobs WHERE job_id=%s", (jid,)).fetchone()
    assert states == ["QUEUED", "RUNNING", "SUCCESS"]
    assert job["status"] == "COMPLETED" and job["next_run_at"] is None       # one-shot: nothing left to schedule
    # the Kubernetes objects carry the guardrail-required shape and the run identity
    j = json.loads(kubectl("-n", "tenant-acme", "get", "job", r["k8s_name"], "-o", "json"))
    assert j["metadata"]["labels"]["jobsched.io/run-id"] == str(r["run_id"]) and j["spec"]["backoffLimit"] == 0
    assert j["spec"]["template"]["spec"]["priorityClassName"] == "jobsched-standard-driver"


def test_a_once_job_starts_at_its_exact_timestamp_although_the_db_is_only_polled_every_2_seconds(engine):
    engine.start()
    due = datetime.now(timezone.utc) + timedelta(seconds=4.0)
    jid = engine.submit(job_cmd("exact", schedule="once", run_at=due))
    run = wait_for(lambda: next((r for r in engine.runs(jid) if r["queued_at"]), None), 40, what="the run to be queued")
    queued = run["queued_at"]
    assert queued >= due - timedelta(milliseconds=50), "published before it was due"
    assert queued - due < timedelta(seconds=1.0), f"published {queued - due} after its due time"
    engine.wait_state(jid, "SUCCESS")


def test_a_failing_job_is_retried_with_backoff_then_dead_lettered(engine, settings, topics):
    engine.start()
    jid = engine.submit(job_cmd("flaky", sim="fail", max_retries=2))
    r = engine.wait_state(jid, "FAILED", timeout=60)
    assert r["attempt"] == 3 and r["dead_lettered"] is True and "exit code 1" in r["error"]       # 1 try + 2 retries
    with engine.pool.connection() as c:
        timeline = [(e["attempt"], e["state"]) for e in c.execute("SELECT attempt, state FROM run_events WHERE run_id=%s ORDER BY attempt, at", (r["run_id"],)).fetchall()]
    assert timeline == [(1, "QUEUED"), (1, "RUNNING"), (1, "RETRYING"), (2, "QUEUED"), (2, "RUNNING"), (2, "RETRYING"),
                        (3, "QUEUED"), (3, "RUNNING"), (3, "FAILED")]
    dead = drain(settings, topics.dead, "t-dead")
    assert len(dead) == 1 and dead[0]["attempts"] == 3 and dead[0]["run"]["run_id"] == str(r["run_id"])
    assert len({x["k8s_name"] for x in [r]}) == 1
    names = kubectl("-n", "tenant-acme", "get", "jobs", "-o", "name").split()
    assert len(names) == 3                                                          # one Kubernetes Job per attempt


def test_exit_code_42_is_not_retried(engine):
    engine.start()
    jid = engine.submit(job_cmd("bad-input", sim="fail42", max_retries=5))
    r = engine.wait_state(jid, "FAILED")
    assert r["attempt"] == 1 and r["dead_lettered"] is True and "PodFailurePolicy" in r["error"]


def test_cancel_stops_a_running_job_and_a_queued_one(engine):
    engine.start()
    jid = engine.submit(job_cmd("long", sim="hang"))
    r = engine.wait_state(jid, "RUNNING")
    engine.bus.send(engine.topics.state, jid, {"type": "run.cancel", "run_id": str(r["run_id"]), "tenant_id": "acme"})
    done = engine.wait_state(jid, "CANCELLED")
    assert done["cancel_requested"] is True
    wait_for(lambda: kubectl("-n", "tenant-acme", "get", "job", r["k8s_name"], "--ignore-not-found", "-o", "name").strip() == "", what="the Kubernetes Job to be deleted")


def test_dead_executor_runs_are_adopted_not_duplicated(engine, settings, topics, pool, cache, bus, submitter_kube, running, kubelet):
    engine.start("consumer", "watcher", "executor")
    jid = engine.submit(job_cmd("survivor", sim="hang"))
    r = engine.wait_state(jid, "RUNNING")
    assert r["executor_id"] == "ex-a"
    engine.executor.crash()                                              # kill -9: no lease cleanup, no goodbye
    engine._ctx[-1].thread.join(10)
    second = Executor(settings, kube=submitter_kube, cache=cache, bus=bus, executor_id="ex-b")
    with running(second):
        wait_for(lambda: engine.runs(jid)[0]["executor_id"] == "ex-b", 30, what="ex-b to adopt the run")
        # the Kubernetes Job was never touched or duplicated; finishing the pod completes the run through the new executor
        assert len(kubectl("-n", "tenant-acme", "get", "jobs", "-o", "name").split()) == 1
        kubelet.finish(next(iter(kubelet.running)), "success", json.dumps({"ok": True}))
        done = engine.wait_state(jid, "SUCCESS")
    assert done["executor_id"] == "ex-b" and done["output"] == {"ok": True} and done["attempt"] == 1
