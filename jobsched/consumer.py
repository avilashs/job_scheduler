"""Consumer Service: the only component that writes the job database.

Everything that changes state is a command on the Kafka topic <prefix>.state, keyed by job id so one job's
commands stay ordered. The service applies them in batches (one DB transaction per batch) and commits the Kafka
offset only after the transaction. A crash therefore replays commands, so every handler is idempotent:

  job.upsert   create (INSERT .. DO NOTHING) or edit (UPDATE .. WHERE version = base_version)
  job.status   pause / resume / delete
  job.advance  Watcher moved a job's schedule forward (compare-and-set on next_run_at)
  run.event    a run changed state; applied only if (attempt, state rank) moves forward
  run.cancel   mark a run cancelled and publish the request to Redis for the executors
"""
from __future__ import annotations

import logging
import threading
import time

import psycopg
import redis
from confluent_kafka import TopicPartition
from psycopg.types.json import Jsonb

from . import metrics
from .bus import Bus, Topics, decode, ensure_topics, make_consumer
from .cache import Cache
from .config import Settings
from .db import make_pool

log = logging.getLogger("jobsched.consumer")
TERMINAL_SQL = "('SUCCESS','FAILED','CANCELLED','EXPIRED')"

JOB_INSERT = """
INSERT INTO jobs (job_id, tenant_id, name, description, tags, type, spec, schedule_kind, cron_expr, timezone, run_at,
                  next_run_at, priority, max_retries, timeout_s, retry_backoff_s, queue_timeout_s, on_queue_timeout, max_requeues,
                  status, version, created_by, search_text)
VALUES (%(job_id)s, %(tenant_id)s, %(name)s, %(description)s, %(tags)s, %(job_type)s, %(spec)s, %(schedule_kind)s,
        %(cron_expr)s, %(timezone)s, %(run_at)s, %(next_run_at)s, %(priority)s, %(max_retries)s, %(timeout_s)s,
        %(retry_backoff_s)s, %(queue_timeout_s)s, %(on_queue_timeout)s, %(max_requeues)s, %(status)s, %(version)s, %(actor)s, %(search_text)s)
ON CONFLICT (job_id) DO NOTHING
"""

JOB_EDIT = """
UPDATE jobs SET name = %(name)s, description = %(description)s, tags = %(tags)s, type = %(job_type)s, spec = %(spec)s,
       schedule_kind = %(schedule_kind)s, cron_expr = %(cron_expr)s, timezone = %(timezone)s, run_at = %(run_at)s,
       next_run_at = %(next_run_at)s, priority = %(priority)s, max_retries = %(max_retries)s, timeout_s = %(timeout_s)s,
       retry_backoff_s = %(retry_backoff_s)s, queue_timeout_s = %(queue_timeout_s)s, on_queue_timeout = %(on_queue_timeout)s,
       max_requeues = %(max_requeues)s, status = %(status)s, version = %(version)s, search_text = %(search_text)s,
       updated_at = now()
WHERE job_id = %(job_id)s AND tenant_id = %(tenant_id)s AND version = %(base_version)s AND status <> 'DELETED'
"""

RUN_UPSERT = f"""
INSERT INTO job_runs (run_id, job_id, tenant_id, scheduled_for, trigger, state, attempt, max_retries, priority, lane,
                      executor_id, k8s_namespace, k8s_name, error, reason, output, not_before, dead_lettered,
                      queued_at, started_at, finished_at, owned_since)
VALUES (%(run_id)s, %(job_id)s, %(tenant_id)s, %(scheduled_for)s, %(trigger)s, %(state)s, %(attempt)s, %(max_retries)s,
        %(priority)s, %(lane)s, %(executor_id)s, %(k8s_namespace)s, %(k8s_name)s, %(error)s, %(reason)s, %(output)s,
        %(not_before)s, %(dead)s,
        CASE WHEN %(state)s = 'QUEUED' THEN %(ts)s::timestamptz END,
        CASE WHEN %(state)s = 'RUNNING' THEN %(ts)s::timestamptz END,
        CASE WHEN %(state)s IN {TERMINAL_SQL} THEN %(ts)s::timestamptz END,
        CASE WHEN %(state)s = 'RUNNING' THEN %(ts)s::timestamptz END)
ON CONFLICT (run_id) DO UPDATE SET
    state = EXCLUDED.state,
    attempt = EXCLUDED.attempt,
    executor_id = CASE WHEN EXCLUDED.state = 'QUEUED' THEN NULL ELSE COALESCE(EXCLUDED.executor_id, job_runs.executor_id) END,
    k8s_namespace = CASE WHEN EXCLUDED.state = 'QUEUED' THEN NULL ELSE COALESCE(EXCLUDED.k8s_namespace, job_runs.k8s_namespace) END,
    k8s_name = CASE WHEN EXCLUDED.state = 'QUEUED' THEN NULL ELSE COALESCE(EXCLUDED.k8s_name, job_runs.k8s_name) END,
    error = CASE WHEN EXCLUDED.state = 'SUCCESS' THEN NULL ELSE COALESCE(EXCLUDED.error, job_runs.error) END,
    reason = EXCLUDED.reason,
    output = COALESCE(EXCLUDED.output, job_runs.output),
    not_before = CASE WHEN EXCLUDED.state = 'RETRYING' THEN EXCLUDED.not_before END,
    dead_lettered = job_runs.dead_lettered OR EXCLUDED.dead_lettered,
    queued_at = CASE WHEN EXCLUDED.state = 'QUEUED' THEN EXCLUDED.queued_at ELSE job_runs.queued_at END,
    started_at = CASE WHEN EXCLUDED.state = 'RUNNING' AND job_runs.state <> 'RUNNING' THEN EXCLUDED.started_at ELSE job_runs.started_at END,
    owned_since = CASE WHEN EXCLUDED.state = 'RUNNING' THEN EXCLUDED.owned_since ELSE job_runs.owned_since END,
    finished_at = COALESCE(EXCLUDED.finished_at, job_runs.finished_at),
    updated_at = now()
WHERE job_runs.state NOT IN {TERMINAL_SQL}
  AND ((job_runs.attempt, run_state_rank(job_runs.state)) < (EXCLUDED.attempt, run_state_rank(EXCLUDED.state))
       -- ownership transfer: another executor adopted the still-running Job. Newer event time wins, so a replayed
       -- report from the previous owner can never take the run back.
       OR (job_runs.state = 'RUNNING' AND EXCLUDED.state = 'RUNNING' AND job_runs.attempt = EXCLUDED.attempt
           AND EXCLUDED.executor_id IS NOT NULL AND job_runs.executor_id IS DISTINCT FROM EXCLUDED.executor_id
           AND EXCLUDED.owned_since > COALESCE(job_runs.owned_since, '-infinity'::timestamptz)))
"""


def _job_upsert(conn, c: dict) -> list:
    p = dict(c)
    p["spec"], p["tags"] = Jsonb(c["spec"]), list(c.get("tags", []))
    for k in ("retry_backoff_s", "queue_timeout_s", "on_queue_timeout", "max_requeues"):
        p.setdefault(k, None)
    if c.get("base_version") is None:
        conn.execute(JOB_INSERT, p)
    else:
        n = conn.execute(JOB_EDIT, p).rowcount
        if n == 0:
            log.warning("edit of job %s dropped: version is no longer %s", c["job_id"], c["base_version"])
    return [("pending_del", c["job_id"])]        # the DB row is the truth now; stop serving the submit-time copy


def _job_status(conn, c: dict) -> list:
    conn.execute(
        "UPDATE jobs SET status = %(status)s, "
        "next_run_at = CASE WHEN %(set_next)s THEN %(next_run_at)s::timestamptz ELSE next_run_at END, "
        "version = version + 1, updated_at = now() "
        "WHERE job_id = %(job_id)s AND tenant_id = %(tenant_id)s AND status <> 'DELETED' AND status <> %(status)s",
        {"status": c["status"], "set_next": "next_run_at" in c, "next_run_at": c.get("next_run_at"),
         "job_id": c["job_id"], "tenant_id": c["tenant_id"]})
    return []


def _job_advance(conn, c: dict) -> list:
    conn.execute(
        "UPDATE jobs SET next_run_at = %(next)s::timestamptz, status = %(status)s, last_scheduled_at = %(sched)s::timestamptz, "
        "updated_at = now() WHERE job_id = %(job_id)s AND status = 'ACTIVE' AND next_run_at = %(expected)s::timestamptz",
        {"next": c.get("next_run_at"), "status": c["status"], "sched": c["scheduled_for"],
         "job_id": c["job_id"], "expected": c["expected_next_run_at"]})
    return []


def _run_event(conn, c: dict) -> list:
    p = {k: c.get(k) for k in ("run_id", "job_id", "tenant_id", "scheduled_for", "state", "attempt", "max_retries",
                               "priority", "lane", "executor_id", "k8s_namespace", "k8s_name", "error", "reason",
                               "not_before", "ts")}
    p["trigger"] = c.get("trigger") or "schedule"
    p["dead"] = bool(c.get("dead_lettered"))
    p["output"] = Jsonb(c["output"]) if c.get("output") is not None else None
    conn.execute(RUN_UPSERT, p)
    conn.execute("INSERT INTO run_events (run_id, attempt, state, at, reason, executor_id, detail) "
                 "VALUES (%s, %s, %s, %s::timestamptz, %s, %s, %s) ON CONFLICT DO NOTHING",
                 (c["run_id"], c["attempt"], c["state"], c["ts"], c.get("reason"), c.get("executor_id"),
                  (c.get("error") or "")[:1000] or None))
    # An expired run must never start later: flag it like a cancel so a copy still sitting in Redis or a Kafka lane is dropped.
    return [("cancel_add", c["run_id"])] if c["state"] == "EXPIRED" else []


def _run_cancel(conn, c: dict) -> list:
    row = conn.execute(
        "UPDATE job_runs SET cancel_requested = true, updated_at = now(), "
        "state = CASE WHEN state = 'RETRYING' THEN 'CANCELLED' ELSE state END, "
        "finished_at = CASE WHEN state = 'RETRYING' THEN now() ELSE finished_at END "
        f"WHERE run_id = %s AND tenant_id = %s AND state NOT IN {TERMINAL_SQL} RETURNING state, attempt",
        (c["run_id"], c["tenant_id"])).fetchone()
    if row is None:
        return []
    if row["state"] == "CANCELLED":
        conn.execute("INSERT INTO run_events (run_id, attempt, state, reason) VALUES (%s, %s, 'CANCELLED', 'CancelledWhileWaiting') "
                     "ON CONFLICT DO NOTHING", (c["run_id"], row["attempt"]))
    metrics.CANCELS.labels("requested").inc()
    return [("cancel_add", c["run_id"])]


def _run_requeue(conn, c: dict) -> list:
    """The sweeper moved a stale QUEUED run back to scheduled. Compare-and-set on the counter makes replays no-ops;
    queued_at restarts so the run gets a fresh timeout."""
    conn.execute("UPDATE job_runs SET requeue_count = requeue_count + 1, queued_at = now(), reason = 'RequeuedAfterQueueTimeout', "
                 "updated_at = now() WHERE run_id = %s AND tenant_id = %s AND state = 'QUEUED' AND requeue_count = %s",
                 (c["run_id"], c["tenant_id"], c["expected"]))
    return []


HANDLERS = {"run.requeue": _run_requeue, "job.upsert": _job_upsert, "job.status": _job_status, "job.advance": _job_advance,
            "run.event": _run_event, "run.cancel": _run_cancel}


class ConsumerService:
    def __init__(self, s: Settings, *, pool=None, cache: Cache | None = None, bus: Bus | None = None):
        self.s, self.topics = s, Topics(s)
        self.pool = pool or make_pool(s, autocommit=False, max_size=4)
        self.cache = cache or Cache(s)
        self.bus = bus or Bus(s)
        self.stop = threading.Event()
        self.applied = 0

    # -- one batch ----------------------------------------------------------------------------
    def process(self, items: list[tuple[object, dict | None]]) -> None:
        """Apply a batch atomically. Poison commands are dead-lettered one by one; transient errors retry the batch."""
        delay = 0.5
        while not self.stop.is_set():
            try:
                effects, poison = [], []
                with self.pool.connection() as conn:
                    for msg, cmd in items:
                        handler = HANDLERS.get((cmd or {}).get("type"))
                        if handler is None:
                            poison.append((msg, cmd, "unknown or malformed command"))
                            continue
                        try:
                            with conn.transaction():           # savepoint: one bad command cannot sink the batch
                                effects += handler(conn, cmd)
                        except (psycopg.DataError, psycopg.IntegrityError, KeyError, ValueError, TypeError) as e:
                            poison.append((msg, cmd, f"{type(e).__name__}: {e}"))
                for kind, arg in effects:
                    if kind == "cancel_add":
                        self.cache.cancel_add(arg)
                    elif kind == "pending_del":
                        self.cache.pending_del(arg)
                for msg, cmd, why in poison:
                    log.error("dead-lettering command: %s (%s)", why, cmd)
                    metrics.DEAD_LETTERS.labels("poison_command").inc()
                    self.bus.send(self.topics.dead, "state-command", {"reason": "poison_command", "detail": why, "command": cmd,
                                                                      "raw": None if cmd else msg.value().decode(errors="replace")[:2000]})
                self.applied += len(items)
                metrics.CONSUMER_BATCH.observe(len(items))
                return
            except (psycopg.OperationalError, redis.RedisError, RuntimeError) as e:
                log.warning("transient failure applying batch, retrying in %.1fs: %s", delay, e)
                self.stop.wait(delay)
                delay = min(delay * 2, 10)

    # -- main loop ----------------------------------------------------------------------------
    def run(self) -> None:
        ensure_topics(self.s, self.topics)
        consumer = make_consumer(self.s, self.topics.group("consumer"), [self.topics.state])
        last_trim = 0.0
        log.info("consumer service started")
        try:
            while not self.stop.is_set():
                msgs = [m for m in consumer.consume(num_messages=200, timeout=0.5) if not m.error()]
                if time.time() - last_trim > 60:
                    self.cache.cancel_trim()
                    last_trim = time.time()
                if not msgs:
                    continue
                self.process([(m, decode(m)) for m in msgs])
                top: dict[tuple[str, int], int] = {}
                for m in msgs:
                    k = (m.topic(), m.partition())
                    top[k] = max(top.get(k, -1), m.offset())
                consumer.commit(offsets=[TopicPartition(t, p, o + 1) for (t, p), o in top.items()], asynchronous=False)
        finally:
            consumer.close()
