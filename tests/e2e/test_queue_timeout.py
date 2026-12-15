"""Runs that wait too long in QUEUED are moved on: back to scheduled and processed, or expired, with a notification."""
import time
import uuid
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from jobsched.consumer import ConsumerService
from jobsched.events import run_event
from jobsched.executor import Executor
from jobsched.watcher import Watcher

from conftest import drain, job_cmd, kubectl, wait_for


@pytest.fixture
def parts(settings, topics, pool, cache, bus, watcher_kube):
    s = replace(settings, requeue_delay_s=1.0)
    return s, ConsumerService(s, pool=pool, cache=cache, bus=bus), Watcher(s, pool=pool, cache=cache, bus=bus, kube=watcher_kube)


def runs(pool, jid):
    with pool.connection() as c:
        return c.execute("SELECT * FROM job_runs WHERE job_id=%s", (jid,)).fetchall()


def test_a_stale_queued_run_is_moved_back_to_scheduled_notified_and_then_processed(parts, topics, pool, cache, bus, submitter_kube, running, kubelet):
    s, consumer, watcher = parts
    cmd = job_cmd("stuck-then-ok", queue_timeout_s=1, on_queue_timeout="requeue", max_requeues=10)
    with running(consumer), running(watcher):                              # no executor: nothing can start the run
        bus.send(topics.state, cmd["job_id"], cmd)
        r = wait_for(lambda: next((x for x in runs(pool, cmd["job_id"]) if x["requeue_count"] >= 1), None), 40, what="the sweeper to requeue the run")
        assert r["state"] == "QUEUED" and r["reason"] == "RequeuedAfterQueueTimeout"
        ex = Executor(s, kube=submitter_kube, cache=cache, bus=bus, executor_id="ex-late")
        with running(ex):                                                  # an executor finally appears: the run is processed
            done = wait_for(lambda: next((x for x in runs(pool, cmd["job_id"]) if x["state"] == "SUCCESS"), None), 90, what="the requeued run to run")
    assert done["requeue_count"] >= 1 and done["attempt"] == 1
    notes = [n for n in drain(s, topics.notify, "t-notify") if n["type"] == "run.requeued"]
    assert notes and notes[0]["job_id"] == cmd["job_id"] and notes[0]["queue_timeout_s"] == 1 and notes[0]["requeues"] == 1 and notes[0]["waited_s"] >= 1


def test_expire_removes_the_run_notifies_and_it_never_starts_afterwards(parts, topics, pool, cache, bus, submitter_kube, running, kubelet):
    s, consumer, watcher = parts
    cmd = job_cmd("expires", queue_timeout_s=1, on_queue_timeout="expire")
    with running(consumer), running(watcher):
        bus.send(topics.state, cmd["job_id"], cmd)
        r = wait_for(lambda: next((x for x in runs(pool, cmd["job_id"]) if x["state"] == "EXPIRED"), None), 40, what="the run to expire")
        assert r["requeue_count"] == 0 and r["finished_at"] is not None
        assert "waited" in r["error"] and "not started" in r["error"]
        assert cache.cancelled([str(r["run_id"])]) == [True]                # flagged so a copy still in Kafka/Redis is dropped
        ex = Executor(s, kube=submitter_kube, cache=cache, bus=bus, executor_id="ex-after-expiry")
        with running(ex):                                                  # it now consumes the stale message: it must not start it
            time.sleep(8)
    assert kubectl("-n", "tenant-acme", "get", "jobs", "-o", "name").strip() == ""
    assert [x["state"] for x in runs(pool, cmd["job_id"])] == ["EXPIRED"]
    notes = [n for n in drain(s, topics.notify, "t-notify2") if n["type"] == "run.expired"]
    assert len(notes) == 1 and notes[0]["run_id"] == str(r["run_id"]) and notes[0]["queue_timeout_s"] == 1 and "not started" in notes[0]["reason"]


def test_requeues_are_limited_and_the_run_then_expires(parts, topics, pool, cache, bus, running):
    s, consumer, watcher = parts
    cmd = job_cmd("gives-up", queue_timeout_s=1, on_queue_timeout="requeue", max_requeues=1)
    with running(consumer), running(watcher):
        bus.send(topics.state, cmd["job_id"], cmd)
        r = wait_for(lambda: next((x for x in runs(pool, cmd["job_id"]) if x["state"] == "EXPIRED"), None), 60, what="expiry after the requeue limit")
    assert r["requeue_count"] == 1
    kinds = [n["type"] for n in drain(s, topics.notify, "t-notify3")]
    assert kinds.count("run.requeued") == 1 and kinds.count("run.expired") == 1       # exactly once each, even with polls overlapping the consumer lag


def test_a_run_waiting_for_tenant_quota_is_left_to_its_deferral_loop(parts, topics, pool, cache, bus, running):
    s, consumer, watcher = parts
    far = datetime.now(timezone.utc) + timedelta(days=3650)
    cmd = job_cmd("deferred", schedule="once", run_at=far, queue_timeout_s=60)
    rid = str(uuid.uuid4())
    with running(consumer):
        bus.send(topics.state, cmd["job_id"], cmd)
        wait_for(lambda: pool.connection().__enter__().execute("SELECT 1 FROM jobs").fetchone(), what="job")
        run = {"run_id": rid, "job_id": cmd["job_id"], "tenant_id": "acme", "scheduled_for": far.isoformat(), "trigger": "manual", "attempt": 1,
               "max_retries": 2, "priority": 50, "lane": "normal"}
        bus.send(topics.state, cmd["job_id"], run_event(run, "QUEUED", ts=(datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()))
        wait_for(lambda: runs(pool, cmd["job_id"]), what="the QUEUED run")
        cache.mark_deferring(rid, 1, 30)
        assert watcher.sweep_queued() == 0                                  # 10 minutes old, over its 60s limit, but actively deferring
        cache.r.delete(f"jobsched:deferring:{rid}:1")
        assert watcher.sweep_queued() == 1                                  # the deferral loop is gone: the sweeper takes over
        assert watcher.sweep_queued() == 0                                  # and it does not act twice on the same run
