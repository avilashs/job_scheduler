"""Consumer Service: the single writer. Idempotency, ordering and poison handling against real Kafka + Postgres."""
import uuid
from datetime import datetime, timezone

from jobsched.consumer import ConsumerService
from jobsched.events import run_event

from conftest import drain, wait_for

JOB = str(uuid.uuid4())
NOW = datetime.now(timezone.utc).isoformat()


def job_cmd(job_id=JOB, version=1, base_version=None, name="nightly", priority=50, next_run_at=NOW):
    return {"type": "job.upsert", "job_id": job_id, "tenant_id": "acme", "version": version, "base_version": base_version,
            "name": name, "description": "d", "tags": ["etl"], "job_type": "container",
            "spec": {"image": "busybox"}, "schedule_kind": "once", "cron_expr": None, "timezone": "UTC",
            "run_at": next_run_at, "next_run_at": next_run_at, "status": "ACTIVE", "priority": priority, "max_retries": 2,
            "timeout_s": 60, "retry_backoff_s": None, "search_text": f"{name} d etl container", "actor": "u1"}


def run_msg(attempt=1, rid=None):
    return {"run_id": rid or str(uuid.uuid4()), "job_id": JOB, "tenant_id": "acme", "scheduled_for": NOW, "trigger": "schedule",
            "attempt": attempt, "max_retries": 2, "priority": 50, "lane": "normal"}


def send(bus, topics, cmd, key=JOB):
    bus.send(topics.state, key, cmd)


def row(pool, sql, *args):
    with pool.connection() as c:
        return c.execute(sql, args).fetchone()


def test_job_create_is_idempotent_and_edits_use_optimistic_versions(settings, topics, pool, cache, bus, running):
    svc = ConsumerService(settings, pool=pool, cache=cache, bus=bus)
    with running(svc):
        send(bus, topics, job_cmd())
        send(bus, topics, job_cmd())                                         # replay: no second row, no error
        wait_for(lambda: row(pool, "SELECT 1 AS x FROM jobs WHERE job_id=%s", JOB), what="job row")
        send(bus, topics, job_cmd(version=2, base_version=1, name="renamed"))  # valid edit
        send(bus, topics, job_cmd(version=2, base_version=1, name="stale"))    # stale: base_version no longer matches
        wait_for(lambda: row(pool, "SELECT name FROM jobs WHERE job_id=%s", JOB)["name"] == "renamed", what="edit")
        send(bus, topics, job_cmd(version=9, base_version=1, name="stale-2"))
        wait_for(lambda: svc.applied >= 5, what="all commands")
    r = row(pool, "SELECT count(*) AS n, max(name) AS name, max(version) AS v FROM jobs")
    assert (r["n"], r["name"], r["v"]) == (1, "renamed", 2)


def test_run_events_apply_in_any_order_and_never_move_backwards(settings, topics, pool, cache, bus, running):
    svc = ConsumerService(settings, pool=pool, cache=cache, bus=bus)
    rid = str(uuid.uuid4())
    base = run_msg(rid=rid)
    with running(svc):
        send(bus, topics, job_cmd())
        wait_for(lambda: row(pool, "SELECT 1 AS x FROM jobs"), what="job")
        # arrives out of order: RUNNING before QUEUED, then a duplicate, then the terminal state, then a late straggler
        for ev in (run_event(base, "RUNNING", executor_id="ex1", k8s_namespace="tenant-acme", k8s_name="js-x-a1"),
                   run_event(base, "QUEUED"), run_event(base, "RUNNING", executor_id="ex1")):
            send(bus, topics, ev)
        wait_for(lambda: row(pool, "SELECT state FROM job_runs WHERE run_id=%s", rid), what="run row")
        assert row(pool, "SELECT state, executor_id FROM job_runs WHERE run_id=%s", rid) == {"state": "RUNNING", "executor_id": "ex1"}
        send(bus, topics, run_event(base, "RETRYING", error="exit 1", not_before=NOW))          # attempt 1 failed
        r2 = {**base, "attempt": 2}
        send(bus, topics, run_event(r2, "QUEUED"))
        send(bus, topics, run_event(r2, "RUNNING", executor_id="ex2"))
        send(bus, topics, run_event(r2, "SUCCESS", output={"rows": 7}))
        send(bus, topics, run_event(r2, "RUNNING", executor_id="ex3"))                         # late duplicate: ignored
        send(bus, topics, run_event(base, "FAILED"))                                             # old attempt: ignored
        wait_for(lambda: svc.applied >= 10, what="all events")
    r = row(pool, "SELECT state, attempt, executor_id, output, error FROM job_runs WHERE run_id=%s", rid)
    assert (r["state"], r["attempt"], r["executor_id"], r["output"], r["error"]) == ("SUCCESS", 2, "ex2", {"rows": 7}, None)
    with pool.connection() as c:
        timeline = [(e["attempt"], e["state"]) for e in c.execute("SELECT attempt, state FROM run_events WHERE run_id=%s ORDER BY attempt, at", (rid,)).fetchall()]
    assert (1, "RETRYING") in timeline and (2, "SUCCESS") in timeline and len(timeline) == len(set(timeline))


def test_ownership_transfers_to_the_adopting_executor_and_a_stale_report_cannot_take_it_back(settings, topics, pool, cache, bus, running):
    svc = ConsumerService(settings, pool=pool, cache=cache, bus=bus)
    rid = str(uuid.uuid4())
    base = run_msg(rid=rid)
    owner = lambda: row(pool, "SELECT executor_id, started_at FROM job_runs WHERE run_id=%s", rid)
    with running(svc):
        send(bus, topics, job_cmd())
        wait_for(lambda: row(pool, "SELECT 1 AS x FROM jobs"), what="job")
        first = run_event(base, "RUNNING", executor_id="ex-a", ts="2026-01-01T00:00:10+00:00")
        send(bus, topics, first)
        wait_for(lambda: (owner() or {}).get("executor_id") == "ex-a", what="first owner")
        started = owner()["started_at"]
        send(bus, topics, run_event(base, "RUNNING", executor_id="ex-b", ts="2026-01-01T00:05:00+00:00", reason="Adopted"))
        wait_for(lambda: owner()["executor_id"] == "ex-b", what="ownership transfer")
        send(bus, topics, first)                                                           # replay of the old owner's report
        send(bus, topics, run_event(base, "RUNNING", executor_id="ex-c", ts="2026-01-01T00:00:20+00:00"))   # older than ex-b's
        wait_for(lambda: svc.applied >= 5, what="all events")
    assert owner()["executor_id"] == "ex-b"
    assert owner()["started_at"] == started                  # adoption does not reset when the run started


def test_schedule_advance_is_compare_and_set(settings, topics, pool, cache, bus, running):
    svc = ConsumerService(settings, pool=pool, cache=cache, bus=bus)
    nxt = "2030-01-01T00:00:00+00:00"
    with running(svc):
        send(bus, topics, job_cmd())
        wait_for(lambda: row(pool, "SELECT 1 AS x FROM jobs"), what="job")
        adv = {"type": "job.advance", "job_id": JOB, "expected_next_run_at": NOW, "next_run_at": nxt, "status": "ACTIVE", "scheduled_for": NOW}
        send(bus, topics, adv)
        send(bus, topics, {**adv, "next_run_at": "2031-01-01T00:00:00+00:00"})    # a second watcher with the same view: ignored
        wait_for(lambda: svc.applied >= 3, what="advance")
    assert row(pool, "SELECT next_run_at FROM jobs")["next_run_at"] == datetime.fromisoformat(nxt)


def test_cancel_marks_the_run_and_publishes_to_redis(settings, topics, pool, cache, bus, running):
    svc = ConsumerService(settings, pool=pool, cache=cache, bus=bus)
    running_id, retrying_id, done_id = (str(uuid.uuid4()) for _ in range(3))
    with running(svc):
        send(bus, topics, job_cmd())
        wait_for(lambda: row(pool, "SELECT 1 AS x FROM jobs"), what="job")
        send(bus, topics, run_event(run_msg(rid=running_id), "RUNNING", executor_id="ex1"))
        send(bus, topics, run_event(run_msg(rid=retrying_id), "RETRYING"))
        send(bus, topics, run_event(run_msg(rid=done_id), "SUCCESS"))
        wait_for(lambda: row(pool, "SELECT count(*) AS n FROM job_runs")["n"] == 3, what="runs")
        for rid in (running_id, retrying_id, done_id):
            send(bus, topics, {"type": "run.cancel", "run_id": rid, "tenant_id": "acme"})
        send(bus, topics, {"type": "run.cancel", "run_id": running_id, "tenant_id": "lowco"})   # wrong tenant: no effect
        wait_for(lambda: svc.applied >= 8, what="cancels")
    st = lambda rid: row(pool, "SELECT state, cancel_requested AS c FROM job_runs WHERE run_id=%s", rid)
    assert st(running_id) == {"state": "RUNNING", "c": True}          # the executor will stop it
    assert st(retrying_id) == {"state": "CANCELLED", "c": True}       # nothing running: cancelled immediately
    assert st(done_id) == {"state": "SUCCESS", "c": False}            # terminal runs are untouched
    assert cache.cancelled([running_id, retrying_id, done_id]) == [True, True, False]


def test_poison_commands_are_dead_lettered_and_the_rest_of_the_batch_still_applies(settings, topics, pool, cache, bus, running):
    svc = ConsumerService(settings, pool=pool, cache=cache, bus=bus)
    with running(svc):
        bus.send(topics.state, "k", {"type": "job.explode"})
        bus.send(topics.state, "k", {"type": "job.upsert", "job_id": "not-a-uuid"})
        send(bus, topics, job_cmd())
        wait_for(lambda: row(pool, "SELECT 1 AS x FROM jobs"), what="the good command")
        wait_for(lambda: svc.applied >= 3, what="batch")
    dead = drain(settings, topics.dead, "t-dead-reader")
    assert sorted(d["reason"] for d in dead) == ["poison_command", "poison_command"]
