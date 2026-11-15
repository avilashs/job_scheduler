"""Watcher Service.

  Poller    every poll_interval (default 20s) reads the job DB for jobs due within the look-ahead window and puts
            them in a Redis sorted set scored by their exact due time, then advances the job's schedule
  Releaser  every release_tick (default 0.5s) drains the sorted set: due runs are published to the Kafka priority
            lane for their priority. A 20s DB poll therefore still starts jobs at their exact timestamp
  Retries   consumes the retry topic: counts the retry (through the Consumer Service), waits out an exponential
            backoff in the sorted set, then re-queues. Exhausted or non-retryable runs go to the dead-letter topic
  Sweeper   lists executor heartbeat Leases; runs of an executor whose lease expired are re-queued, and the next
            executor attaches to the still-running Kubernetes Job instead of starting a second copy
  Triggers  consumes external event triggers from Kafka

The Watcher never writes the job database: it publishes commands for the Consumer Service. Only the leader (a
PostgreSQL advisory lock) polls and sweeps; the Releaser and consumers run on every replica, and duplicate
publishes are harmless because run ids and Kubernetes names are deterministic.
"""
from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timezone

import psycopg
from confluent_kafka import TopicPartition

from . import db, metrics
from .bus import Bus, Topics, decode, ensure_topics, make_consumer
from .cache import Cache
from .config import Settings
from .events import build_run, run_event
from .kube import Kube
from .schedule import backoff_delay, iso, next_cron, parse_iso, utcnow
from .scheduling import trigger_run

log = logging.getLogger("jobsched.watcher")
LEADER_LOCK = 7_320_001


class Leader:
    """Leadership = holding a PostgreSQL session-level advisory lock; it vanishes with the connection."""

    def __init__(self, dsn: str):
        self.dsn, self.conn, self.has = dsn, None, False

    def acquire(self) -> bool:
        try:
            if self.conn is None or self.conn.closed:
                self.conn, self.has = psycopg.connect(self.dsn, autocommit=True), False
            if self.has:
                self.conn.execute("SELECT 1")
                return True
            self.has = bool(self.conn.execute("SELECT pg_try_advisory_lock(%s)", (LEADER_LOCK,)).fetchone()[0])
            return self.has
        except psycopg.Error:
            self.release()
            return False

    def release(self) -> None:
        try:
            if self.conn is not None:
                self.conn.close()
        finally:
            self.conn, self.has = None, False


class Watcher:
    def __init__(self, s: Settings, *, pool, cache: Cache, bus: Bus, kube: Kube | None = None):
        self.s, self.topics, self.pool, self.cache, self.bus, self.kube = s, Topics(s), pool, cache, bus, kube
        self.stop = threading.Event()
        self.leader = Leader(s.database_url)
        self.polls = 0

    # ---- poller -------------------------------------------------------------------------
    def poll_once(self) -> int:
        with self.pool.connection() as conn:
            jobs = db.due_jobs(conn, self.s.lookahead, self.s.scan_limit)
        queued = 0
        for j in jobs:
            due = j["next_run_at"]
            run = build_run(j, {"namespace": j["namespace"]}, due, trigger="schedule")
            queued += self.cache.schedule_run(run, due.timestamp())        # guard makes this idempotent across replicas
            if j["schedule_kind"] == "cron":
                nxt, status = next_cron(j["cron_expr"], j["timezone"], max(due, utcnow())), "ACTIVE"   # missed ticks coalesce into one run
            else:
                nxt, status = None, "COMPLETED"
            self.bus.send(self.topics.state, str(j["job_id"]), {
                "type": "job.advance", "job_id": str(j["job_id"]), "expected_next_run_at": iso(due),
                "next_run_at": iso(nxt) if nxt else None, "status": status, "scheduled_for": iso(due)}, flush=False)
        self.bus.flush()
        self.cache.mark_poll()
        metrics.WATCHER_LAST_POLL.set(time.time())
        self.polls += 1
        return queued

    # ---- recovery after Redis data loss -------------------------------------------------
    def recover_lost_runs(self) -> int:
        """Redis holds runs between 'scheduled' and 'released' (and retries during their backoff). If it loses them, the DB still
        says a run should exist: re-queue it. Safe when nothing was lost: the scheduling guard makes it a no-op."""
        with self.pool.connection() as conn:
            lost, retries = db.lost_scheduled_runs(conn, self.s.recover_grace_s, 200), db.lost_retries(conn, self.s.recover_grace_s, 200)
        n, now = 0, time.time()
        for j in lost:
            run = build_run(j, {"namespace": j["namespace"]}, j["last_scheduled_at"], trigger="schedule")
            if self.cache.schedule_run(run, now):
                log.warning("re-queueing run %s of job %s: it was lost with the schedule cache", run["run_id"], run["job_id"])
                n += 1
        for r in retries:
            run = build_run(r, {"namespace": r["namespace"]}, r["run_scheduled_for"], attempt=r["run_attempt"] + 1, trigger=r["run_trigger"])
            run["run_id"] = str(r["run_id"])                       # same run (manual/event runs carry a random discriminator)
            if self.cache.schedule_run(run, now):
                log.warning("re-queueing retry %s of run %s: it was lost with the schedule cache", run["attempt"], run["run_id"])
                n += 1
        return n

    # ---- releaser -----------------------------------------------------------------------
    def release_once(self) -> int:
        now = time.time()
        due = self.cache.due(now, 500)
        if not due:
            return 0
        done, released = [], 0
        for member, score in due:
            run = self.cache.get_run(member)
            if run is None:
                log.warning("schedule entry %s has no payload (expired); dropping", member)
            elif self.cache.cancelled([run["run_id"]])[0]:
                self.bus.send(self.topics.state, run["job_id"], run_event(run, "CANCELLED", reason="CancelledBeforeStart"), flush=False)
                metrics.CANCELS.labels("before_release").inc()
            else:
                self.bus.send(self.topics.run(run["lane"]), run["run_id"], run, flush=False)
                self.bus.send(self.topics.state, run["job_id"], run_event(run, "QUEUED"), flush=False)
                metrics.RUNS_PUBLISHED.labels(run["lane"]).inc()
                metrics.SCHEDULE_LAG.observe(max(0.0, now - score))
                released += 1
            done.append(member)
        self.bus.flush()                                   # publish first, remove after: a crash can duplicate, never lose
        self.cache.unschedule(done)
        return released

    def _release_loop(self) -> None:
        while not self.stop.wait(self.s.release_tick_s):
            try:
                self.release_once()
            except Exception as e:   # noqa: BLE001
                log.warning("release failed, will retry: %s", e)

    # ---- retries and dead letters -------------------------------------------------------
    def handle_failure(self, msg: dict) -> None:
        run, now = msg["run"], utcnow()
        if msg.get("deferred"):
            first = run.get("first_deferred_at") or iso(now)
            if (now - parse_iso(first)).total_seconds() > self.s.defer_give_up_s:
                return self.dead_letter(run, "QuotaWaitExceeded", msg.get("error", ""))
            nxt = {**run, "first_deferred_at": first, "deferrals": run.get("deferrals", 0) + 1}
            self.cache.schedule_run(nxt, now.timestamp() + backoff_delay(nxt["deferrals"], self.s.defer_base_s, self.s.defer_max_s))
            return
        attempt = run["attempt"]
        if msg.get("retryable", True) and attempt <= run["max_retries"]:
            delay = backoff_delay(attempt, run.get("retry_backoff_s") or self.s.retry_base_s, self.s.retry_max_s)
            not_before = now.timestamp() + delay
            nxt = {**run, "attempt": attempt + 1, "deferrals": 0, "first_deferred_at": None}
            # count the retry in the DB through the Consumer Service, then wait out the backoff in the sorted set
            self.bus.send(self.topics.state, run["job_id"], run_event(
                run, "RETRYING", error=msg.get("error"), reason=msg.get("reason"), executor_id=msg.get("executor_id"),
                not_before=iso(datetime.fromtimestamp(not_before, timezone.utc))))
            self.cache.schedule_run(nxt, not_before)
            metrics.RETRIES.inc()
        else:
            self.dead_letter(run, msg.get("reason") or "Failed", msg.get("error", ""))

    def dead_letter(self, run: dict, reason: str, error: str) -> None:
        self.bus.send(self.topics.state, run["job_id"], run_event(run, "FAILED", error=error, reason=reason, dead_lettered=True), flush=False)
        self.bus.send(self.topics.dead, run["run_id"], {"run": run, "reason": reason, "error": error, "attempts": run["attempt"]}, flush=False)
        self.bus.flush()
        metrics.DEAD_LETTERS.labels(reason).inc()
        metrics.RUN_RESULTS.labels("dead").inc()

    def _consume_loop(self, topic: str, group: str, handler) -> None:
        c = make_consumer(self.s, self.topics.group(group), [topic])
        try:
            while not self.stop.is_set():
                msgs = [m for m in c.consume(num_messages=50, timeout=0.5) if not m.error()]
                for m in msgs:
                    v = decode(m)
                    try:
                        if v is not None:
                            handler(v)
                    except Exception:   # noqa: BLE001 - one bad message must not stall the topic
                        log.exception("failed to handle message on %s: %s", topic, v)
                if msgs:
                    top: dict[tuple[str, int], int] = {}
                    for m in msgs:
                        top[(m.topic(), m.partition())] = max(top.get((m.topic(), m.partition()), -1), m.offset())
                    c.commit(offsets=[TopicPartition(t, p, o + 1) for (t, p), o in top.items()], asynchronous=False)
        finally:
            c.close()

    # ---- external event triggers --------------------------------------------------------
    def handle_trigger(self, msg: dict) -> None:
        """{"tenant_id": ..., "job_id": ..., "key": "<event id>"}: one run per distinct key."""
        if not {"tenant_id", "job_id", "key"} <= msg.keys():
            log.warning("ignoring malformed trigger %s", msg)
            return
        with self.pool.connection() as conn:
            if trigger_run(conn, self.cache, msg["tenant_id"], msg["job_id"], trigger="event", key=str(msg["key"])) is None:
                log.warning("trigger for unknown job %s/%s", msg["tenant_id"], msg["job_id"])

    # ---- executor liveness --------------------------------------------------------------
    def sweep_executors(self) -> int:
        if self.kube is None:
            return 0
        now, live, expired = utcnow(), [], []
        for lease in self.kube.list_leases(self.s.lease_namespace):
            dur = lease.spec.lease_duration_seconds or self.s.lease_duration_s
            age = (now - lease.spec.renew_time).total_seconds() if lease.spec.renew_time else float("inf")
            (expired if age > dur + 1 else live).append(lease)
        with self.pool.connection() as conn:
            orphans = db.runs_of_executors_not_in(conn, [l.spec.holder_identity for l in live])
        requeued = 0
        for r in orphans:
            if not self.cache.once(f"adopt:{r['run_id']}:{r['attempt']}", 60):
                continue
            run = self.cache.get_run_by(str(r["run_id"]), r["attempt"])
            if run is None:
                log.error("run %s lost its executor %s and its payload expired", r["run_id"], r["executor_id"])
                continue
            log.warning("executor %s is gone: re-queueing run %s attempt %s", r["executor_id"], r["run_id"], r["attempt"])
            self.bus.send(self.topics.run(run["lane"]), run["run_id"], run)     # same attempt => same Job name => adopted
            requeued += 1
        for lease in expired:
            self.kube.delete_lease(self.s.lease_namespace, lease.metadata.name)
        return requeued

    # ---- main ---------------------------------------------------------------------------
    def run(self) -> None:
        ensure_topics(self.s, self.topics)
        threads = [threading.Thread(target=self._release_loop, name="releaser", daemon=True),
                   threading.Thread(target=self._consume_loop, args=(self.topics.retry, "watcher-retry", self.handle_failure), name="retries", daemon=True),
                   threading.Thread(target=self._consume_loop, args=(self.topics.triggers, "watcher-triggers", self.handle_trigger), name="triggers", daemon=True)]
        for t in threads:
            t.start()
        log.info("watcher started")
        try:
            while not self.stop.is_set():
                try:
                    if self.leader.acquire():
                        for step in (self.poll_once, self.recover_lost_runs, self.sweep_executors):
                            try:
                                step()
                            except Exception as e:   # noqa: BLE001 - one failing step must not stop the others
                                log.warning("%s failed: %s", step.__name__, e)
                except Exception as e:   # noqa: BLE001
                    log.warning("poll cycle failed: %s", e)
                self.stop.wait(self.s.poll_interval_s)
        finally:
            self.stop.set()
            self.leader.release()          # hand leadership over NOW: closing the Kafka consumers below can take seconds
            for t in threads:
                t.join(5)
