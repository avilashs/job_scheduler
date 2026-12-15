"""Failure modes: Redis data loss, saturated executors, and a stalled Kubernetes API."""
import time
import uuid
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from jobsched.consumer import ConsumerService
from jobsched.events import run_event
from jobsched.executor import Executor
from jobsched.watcher import Watcher
from jobsched.schedule import run_id_for

from conftest import drain, job_cmd, kubectl, wait_for


def persisted_job(pool, jid):
    with pool.connection() as c:
        return c.execute("SELECT * FROM jobs WHERE job_id=%s", (jid,)).fetchone()


def test_scheduled_runs_lost_with_redis_are_recovered_from_the_database(settings, topics, pool, cache, bus, watcher_kube, running):
    s = replace(settings, recover_grace_s=0.5)
    consumer, watcher = ConsumerService(s, pool=pool, cache=cache, bus=bus), Watcher(s, pool=pool, cache=cache, bus=bus, kube=watcher_kube)
    with running(consumer):
        cmd = job_cmd("lost-in-redis")
        bus.send(topics.state, cmd["job_id"], cmd)
        wait_for(lambda: persisted_job(pool, cmd["job_id"]), what="job row")
        assert watcher.poll_once() == 1                                   # run queued in Redis; the schedule moves on at once
        job = wait_for(lambda: (lambda j: j if j["status"] == "COMPLETED" else None)(persisted_job(pool, cmd["job_id"])), what="schedule advanced")
        cache.r.flushdb()                                                 # Redis loses everything before the run was released
        assert cache.schedule_size() == 0
        time.sleep(0.8)
        assert watcher.recover_lost_runs() == 1                           # the DB says "scheduled at T" but no run exists for T
        assert watcher.release_once() == 1
        msgs = drain(settings, topics.run("normal"), "t-recover")
        assert [m["run_id"] for m in msgs] == [run_id_for(cmd["job_id"], job["last_scheduled_at"])]      # the same deterministic run id
        # the run is persisted as QUEUED; recovery now finds nothing to do, and a second pass cannot duplicate it
        wait_for(lambda: pool.connection().__enter__().execute("SELECT 1 FROM job_runs").fetchone(), what="QUEUED event applied")
        assert watcher.recover_lost_runs() == 0


def test_a_retry_waiting_in_redis_is_recovered_after_redis_loses_it(settings, topics, pool, cache, bus, watcher_kube, running):
    s = replace(settings, recover_grace_s=0.5)
    consumer, watcher = ConsumerService(s, pool=pool, cache=cache, bus=bus), Watcher(s, pool=pool, cache=cache, bus=bus, kube=watcher_kube)
    with running(consumer):
        cmd = job_cmd("retrying", schedule="once", run_at=datetime.now(timezone.utc) + timedelta(days=3650), max_retries=3)
        bus.send(topics.state, cmd["job_id"], cmd)
        job = wait_for(lambda: persisted_job(pool, cmd["job_id"]), what="job row")
        rid = str(uuid.uuid4())
        run = {"run_id": rid, "job_id": cmd["job_id"], "tenant_id": "acme", "scheduled_for": datetime.now(timezone.utc).isoformat(), "trigger": "manual",
               "attempt": 1, "max_retries": 3, "priority": 50, "lane": "normal"}
        past = (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat()
        bus.send(topics.state, cmd["job_id"], run_event(run, "RETRYING", error="boom", not_before=past))   # attempt 1 failed; its retry lived only in Redis
        wait_for(lambda: pool.connection().__enter__().execute("SELECT 1 FROM job_runs WHERE state='RETRYING'").fetchone(), what="RETRYING row")
        time.sleep(0.8)
        assert watcher.recover_lost_runs() == 1
        assert watcher.release_once() == 1
        [msg] = drain(settings, topics.run("normal"), "t-recover-retry")
        assert (msg["run_id"], msg["attempt"], msg["trigger"]) == (rid, 2, "manual")        # same run, next attempt, original trigger
        assert watcher.recover_lost_runs() == 0                                                # the guard prevents scheduling it twice


def test_a_saturated_executor_keeps_its_kafka_membership(settings, topics, pool, cache, bus, submitter_kube, watcher_kube, running, kubelet):
    """With every slot busy for longer than max.poll.interval the executor must keep polling (paused), or Kafka evicts it."""
    s = replace(settings, max_concurrent=1, kafka_max_poll_interval_ms=6000)
    ex = Executor(s, kube=submitter_kube, cache=cache, bus=bus, executor_id="ex-sat")
    consumer, watcher = ConsumerService(s, pool=pool, cache=cache, bus=bus), Watcher(s, pool=pool, cache=cache, bus=bus, kube=watcher_kube)
    with running(consumer), running(watcher), running(ex):
        first = job_cmd("holds-the-slot", sim="hang")
        bus.send(topics.state, first["job_id"], first)
        wait_for(lambda: kubelet.running, 40, what="the first job running")
        time.sleep(3)
        before = ex.consumer.assign_events
        second = job_cmd("waits-for-a-slot")
        bus.send(topics.state, second["job_id"], second)
        time.sleep(10)                                                    # longer than max.poll.interval.ms (6s) with the only slot taken
        kubelet.finish(next(iter(kubelet.running)), "success")
        wait_for(lambda: pool.connection().__enter__().execute(
            "SELECT 1 FROM job_runs WHERE job_id=%s AND state='SUCCESS'", (second["job_id"],)).fetchone(), 60, what="the waiting job to run")
        # An evicted consumer only notices when it polls again, so check after the slot is free: the group must not have rebalanced.
        assert ex.consumer.assign_events == before, "the executor was evicted from its consumer group while saturated"
