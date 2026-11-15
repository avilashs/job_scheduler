"""Job Consumer Service + Job Executor.

JobConsumer   pulls runs from the priority lanes: urgent first, then high/normal/low by weight (default 100:10:1),
              and only while the executor has a free slot (backpressure).
Executor      renders the run into Kubernetes objects, passes the tenant-quota check, creates them, then tracks the
              Job with ONE label-filtered watch (not one poll per run). Alongside it runs
                - a heartbeat: a Lease renewed every few seconds (the Kubernetes-native analogue of a ZooKeeper
                  ephemeral node); if the executor dies the Watcher notices the lease expiring and re-queues its runs
                - a cancel poller: runs flagged in Redis are stopped by deleting their Job
              Failures are not decided here: the executor publishes them to the retry topic and the Watcher decides
              (retry with backoff, or dead-letter).

Duplicate or re-delivered runs are harmless: Job names are deterministic, so a second create answers 409
AlreadyExists and the executor simply attaches to the existing Job ("adopts" it).
"""
from __future__ import annotations

import collections
import logging
import re
import socket
import threading
import time
import uuid
from dataclasses import dataclass

from confluent_kafka import TopicPartition

from . import metrics, quota
from .bus import Bus, Topics, decode, ensure_topics, make_consumer
from .cache import Cache
from .config import Settings
from .events import k8s_ref, run_event
from .kube import Kube, KubeError
from .priority import LANES, WeightedLanes, parse_weights
from .runners import render_run

log = logging.getLogger("jobsched.executor")


class JobConsumer:
    """Job Consumer Service: weighted, back-pressured reads from the priority lanes."""

    PREFETCH = 20

    def __init__(self, s: Settings, topics: Topics):
        self.topics = topics
        # One consumer group PER LANE: lanes join and rebalance independently (one shared group would rebalance
        # all four lanes every time any lane's consumer joined, which made startup take tens of seconds).
        self.consumers = {lane: make_consumer(s, topics.group(f"executor-{lane}"), [topics.run(lane)], on_assign=self._on_assign,
                                              **{"max.poll.interval.ms": s.kafka_max_poll_interval_ms}) for lane in LANES}
        self.assign_events = 0
        self.paused = False
        self.buf: dict[str, collections.deque] = {lane: collections.deque() for lane in LANES}
        self.wrr = WeightedLanes(parse_weights(s.lane_weights))
        self.pending: dict[tuple[str, int], int] = {}
        self.ready = False

    def _on_assign(self, _consumer, _partitions) -> None:
        self.assign_events += 1
        self.ready = False                       # new partitions (startup or rebalance): re-check before picking again

    def set_saturated(self, saturated: bool) -> None:
        """No free slot: stop fetching (pause) but keep polling. A consumer that does not poll for max.poll.interval.ms
        (5 min by default) is evicted from its group, which long-running jobs holding every slot would otherwise cause."""
        if saturated:
            for lane, c in self.consumers.items():
                parts = c.assignment()
                if parts:
                    c.pause(parts)                 # idempotent; also covers partitions assigned after a rebalance
                m = c.poll(0)                      # keeps the membership alive; paused partitions return nothing
                if m is not None and not m.error():
                    self.buf[lane].append(m)
            self.paused = True
        elif self.paused:
            for c in self.consumers.values():
                parts = c.assignment()
                if parts:
                    c.resume(parts)
            self.paused = False

    @staticmethod
    def _backlog(c) -> bool:
        """True if the broker holds messages this consumer has not been given yet (compares committed offsets to the log end)."""
        parts = c.assignment()
        for tp in c.committed(parts, timeout=10) if parts else []:
            low, high = c.get_watermark_offsets(tp, timeout=10, cached=False)
            if high > (tp.offset if tp.offset >= 0 else low):
                return True
        return False

    def wait_ready(self, timeout: float = 20.0) -> None:
        """Never serve a lower lane while a higher lane has backlog that simply has not arrived yet. Every lane consumer joins
        its group independently, so after a (re)start the first lane to be assigned would otherwise be served first."""
        deadline = time.time() + timeout
        for lane, c in self.consumers.items():
            while time.time() < deadline and not c.assignment():
                self.buf[lane].extend(m for m in c.consume(num_messages=self.PREFETCH, timeout=0.2) if not m.error())
        for lane, c in self.consumers.items():
            while time.time() < deadline and not self.buf[lane] and self._backlog(c):
                self.buf[lane].extend(m for m in c.consume(num_messages=self.PREFETCH, timeout=0.3) if not m.error())
        self.ready = True

    def _fill(self) -> None:
        for lane, c in self.consumers.items():
            if self.buf[lane]:
                continue
            for m in c.consume(num_messages=self.PREFETCH, timeout=0.0):
                if m.error():
                    log.warning("kafka error on lane %s: %s", lane, m.error())
                else:
                    self.buf[lane].append(m)

    def next(self, timeout: float = 0.3):
        """-> (lane, message) or None. Strict priority for urgent, weighted round-robin for the rest."""
        end = time.time() + timeout
        while True:
            if not self.ready:
                self.wait_ready()
            self._fill()
            if not self.ready:                  # a rebalance fired during the fetch: re-check before choosing a lane
                continue
            lane = "urgent" if self.buf["urgent"] else self.wrr.pick({l for l in LANES if l != "urgent" and self.buf[l]})
            if lane:
                return lane, self.buf[lane].popleft()
            if time.time() >= end:
                return None
            time.sleep(0.02)

    def ack(self, lane: str, msg) -> None:
        k = (lane, msg.partition())
        self.pending[k] = max(self.pending.get(k, 0), msg.offset() + 1)

    def commit(self) -> None:
        for (lane, part), off in list(self.pending.items()):
            self.consumers[lane].commit(offsets=[TopicPartition(self.topics.run(lane), part, off)], asynchronous=False)
        self.pending.clear()

    def close(self) -> None:
        for c in self.consumers.values():
            c.close()


@dataclass
class Tracked:
    run: dict
    ns: str
    name: str
    since: float
    cancelling: bool = False


def job_outcome(job) -> tuple[str, str | None, str | None]:
    """('success'|'failed'|'running', reason, message) from a Job's conditions."""
    for c in job.status.conditions or []:
        if c.status == "True" and c.type == "Complete":
            return "success", None, None
        if c.status == "True" and c.type == "Failed":
            return "failed", c.reason, c.message
    return "running", None, None


class Executor:
    def __init__(self, s: Settings, *, kube: Kube, cache: Cache, bus: Bus, executor_id: str | None = None):
        self.s, self.topics, self.kube, self.cache, self.bus = s, Topics(s), kube, cache, bus
        self.id = re.sub(r"[^a-z0-9-]", "-", (executor_id or s.executor_id or f"{socket.gethostname()}-{uuid.uuid4().hex[:6]}").lower())[:50]
        self.lease = f"jobsched-executor-{self.id}"
        self.stop = threading.Event()
        self.abrupt = False                         # tests: simulate kill -9 (no lease cleanup, no offset commit)
        self.fenced = False
        self.tracked: dict[str, Tracked] = {}
        self.lock = threading.RLock()
        self.last_renew_ok = time.time()
        self._quotas: dict[str, tuple[float, list]] = {}
        self.consumer: JobConsumer | None = None
        self.threads: list[threading.Thread] = []

    # ---- lifecycle ----------------------------------------------------------------------
    def crash(self) -> None:
        self.abrupt = True
        self.stop.set()

    def run(self) -> None:
        ensure_topics(self.s, self.topics)
        self.consumer = JobConsumer(self.s, self.topics)
        self.heartbeat_once()
        for target, name in ((self._heartbeat_loop, "heartbeat"), (self._watch_loop, "watch"), (self._cancel_loop, "cancel")):
            t = threading.Thread(target=target, name=f"{self.id}-{name}", daemon=True)
            t.start()
            self.threads.append(t)
        log.info("executor %s started (slots=%d)", self.id, self.s.max_concurrent)
        last_commit = 0.0
        try:
            while not self.stop.is_set():
                if self.fenced:
                    log.error("executor %s lost its heartbeat lease and fenced itself", self.id)
                    break
                with self.lock:
                    free = self.s.max_concurrent - len(self.tracked)
                metrics.EXECUTOR_SLOTS_USED.set(self.s.max_concurrent - free)
                self.consumer.set_saturated(free <= 0)
                got = self.consumer.next(0.3) if free > 0 else None
                if got is None:
                    self.stop.wait(0.05 if free <= 0 else 0)
                else:
                    lane, msg = got
                    run = decode(msg)
                    if run is None or not {"run_id", "job_id", "type", "spec", "attempt"} <= run.keys():
                        self.bus.send(self.topics.dead, "malformed", {"reason": "malformed_run", "raw": (msg.value() or b"")[:2000].decode(errors="replace")})
                    else:
                        try:
                            self.handle_run(run)
                        except Exception as e:   # noqa: BLE001 - never lose a run to a bug; the Watcher will decide
                            log.exception("handling run %s failed", run.get("run_id"))
                            self.fail(run, retryable=True, reason="ExecutorError", error=f"{type(e).__name__}: {e}")
                    self.consumer.ack(lane, msg)
                if time.time() - last_commit > 0.2 and not self.abrupt:
                    self.consumer.commit()
                    last_commit = time.time()
        finally:
            self.stop.set()
            for t in self.threads:
                t.join(5)
            if not self.abrupt:
                try:
                    self.consumer.commit()
                    self.kube.delete_lease(self.s.lease_namespace, self.lease)     # tell the Watcher now: adopt my runs
                except Exception as e:   # noqa: BLE001
                    log.warning("graceful shutdown: %s", e)
            self.consumer.close()

    # ---- handling one run ---------------------------------------------------------------
    def handle_run(self, run: dict) -> None:
        rid = run["run_id"]
        if self.cache.cancelled([rid])[0]:
            self.emit(run, "CANCELLED", reason="CancelledBeforeStart")
            metrics.CANCELS.labels("before_start").inc()
            return
        ns, name = k8s_ref(run)
        try:
            exists = self.kube.get_job(ns, name) is not None
        except KubeError:
            exists = False
        why = None if exists else self.admission(run)   # an existing Job (re-delivery, adoption) already holds its quota
        if why:
            self.defer(run, why)
            return
        objs = render_run(run, self.s, self.id)
        with self.lock:
            self.tracked[rid] = Tracked(run, ns, name, time.time())
        adopted = False
        try:
            for i in range(self.s.submit_attempts):
                try:
                    adopted = self.submit(objs)
                    break
                except KubeError as e:
                    if e.kind != "transient" or i == self.s.submit_attempts - 1:
                        raise
                    self.stop.wait(min(2 ** i, 5))
        except KubeError as e:
            self.untrack(rid)
            if e.kind == "quota":
                self.defer(run, e.message)
            elif e.kind == "rejected":
                self.fail(run, retryable=False, reason="Rejected", error=e.message)
            else:
                self.fail(run, retryable=True, reason="SubmitError", error=e.message)
            return
        self.emit(run, "RUNNING", executor_id=self.id, k8s_namespace=ns, k8s_name=name, reason="Adopted" if adopted else None)
        metrics.RUNS_STARTED.labels(run["lane"], run["type"]).inc()
        if adopted:
            metrics.ADOPTIONS.inc()
            job = self.kube.get_job(ns, name)          # it may already have finished while nobody was watching
            if job is not None:
                self.on_job("ADDED", job)

    def submit(self, objs: list[dict]) -> bool:
        """Create the objects. True when the Job already existed (we adopt it instead of starting a second copy)."""
        adopted = False
        for o in objs:
            try:
                self.kube.create(o)
            except KubeError as e:
                if e.kind != "exists":
                    raise
                adopted = adopted or o["kind"] == "Job"
        return adopted

    def admission(self, run: dict) -> str | None:
        ns, now = run["namespace"], time.time()
        cached = self._quotas.get(ns)
        if cached is None or now - cached[0] > 2.0:
            try:
                cached = self._quotas[ns] = (now, self.kube.quotas(ns))
            except KubeError:
                return None                              # no quota information: let the cluster decide
        return quota.check(run, cached[1], {f"jobsched-{run['tier']}-driver", f"jobsched-{run['tier']}-executor"})

    # ---- reporting ----------------------------------------------------------------------
    def emit(self, run: dict, state: str, **extra) -> None:
        self.bus.send(self.topics.state, run["job_id"], run_event(run, state, **extra))

    def fail(self, run: dict, *, retryable: bool, reason: str, error: str, deferred: bool = False) -> None:
        """Hand a failed attempt to the Watcher through the retry topic; it decides retry vs dead letter."""
        metrics.RUN_RESULTS.labels("deferred" if deferred else "failed").inc()
        self.bus.send(self.topics.retry, run["run_id"], {"run": run, "retryable": retryable, "reason": reason,
                                                         "error": error[:2000], "deferred": deferred, "executor_id": self.id})

    def defer(self, run: dict, why: str) -> None:
        metrics.DEFERRALS.inc()
        self.fail(run, retryable=True, reason="TenantQuotaExhausted", error=why, deferred=True)

    def untrack(self, rid: str) -> Tracked | None:
        with self.lock:
            return self.tracked.pop(rid, None)

    # ---- Job events (the single watch) --------------------------------------------------
    def on_job(self, ev_type: str, job) -> None:
        labels = job.metadata.labels or {}
        rid = labels.get("jobsched.io/run-id")
        with self.lock:
            t = self.tracked.get(rid)
        if t is None or str(t.run["attempt"]) != labels.get("jobsched.io/attempt"):
            return
        if ev_type == "DELETED":
            if self.untrack(rid) and not t.cancelling:
                self.fail(t.run, retryable=True, reason="JobDeleted", error="the Kubernetes Job was deleted before it finished")
            return
        outcome, reason, message = job_outcome(job)
        if outcome == "running" or self.untrack(rid) is None:
            return
        res = self.kube.pod_result(t.ns, t.name)
        if outcome == "success":
            metrics.RUN_RESULTS.labels("success").inc()
            self.emit(t.run, "SUCCESS", executor_id=self.id, k8s_namespace=t.ns, k8s_name=t.name, output=parse_output(res.get("message")))
        else:
            detail = f"{reason}: {message}" + (f" (exit code {res['exit_code']})" if res.get("exit_code") is not None else "")
            if res.get("message"):
                detail += f" | {res['message'][-500:]}"
            self.fail(t.run, retryable=reason != "PodFailurePolicy", reason=reason or "JobFailed", error=detail)

    def _watch_loop(self) -> None:
        self.kube.watch_jobs(self.on_job, self.stop)

    # ---- cancel -------------------------------------------------------------------------
    def _cancel_loop(self) -> None:
        while not self.stop.wait(self.s.cancel_poll_s):
            with self.lock:
                ids = list(self.tracked)
            try:
                for rid, flagged in zip(ids, self.cache.cancelled(ids)):
                    if flagged:
                        self.cancel_run(rid)
            except Exception as e:   # noqa: BLE001
                log.warning("cancel poll: %s", e)

    def cancel_run(self, rid: str) -> None:
        t = self.untrack(rid)
        if t is None:
            return
        t.cancelling = True
        self.kube.delete_job(t.ns, t.name)
        if t.run["type"] == "spark":
            self.kube.delete_configmap(t.ns, f"{t.name}-executor-template")
        metrics.CANCELS.labels("running").inc()
        self.emit(t.run, "CANCELLED", executor_id=self.id, k8s_namespace=t.ns, k8s_name=t.name, reason="CancelRequested")

    # ---- heartbeat ----------------------------------------------------------------------
    def heartbeat_once(self) -> None:
        self.kube.renew_lease(self.s.lease_namespace, self.lease, self.s.lease_duration_s, self.id)
        self.last_renew_ok = time.time()

    def _heartbeat_loop(self) -> None:
        while not self.stop.wait(self.s.lease_renew_s):
            try:
                self.heartbeat_once()
            except Exception as e:   # noqa: BLE001
                log.warning("heartbeat failed: %s", e)
            if time.time() - self.last_renew_ok > self.s.lease_duration_s:
                self.fenced = True                      # others may adopt our runs now; stop acting
                return


def parse_output(message: str | None) -> dict | None:
    """Small results come back through the container's termination message: a JSON object, or free text."""
    if not message:
        return None
    import json
    try:
        v = json.loads(message)
        return v if isinstance(v, dict) else {"value": v}
    except ValueError:
        return {"message": message[-4000:]}
