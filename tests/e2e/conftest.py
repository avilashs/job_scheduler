"""Fixtures for the end-to-end tests. They need the services started by tests/e2e/harness.sh (see env vars there)."""
from __future__ import annotations

import os
import threading
import time
import uuid

import pytest

if "JOBSCHED_DATABASE_URL" not in os.environ:
    pytest.skip("start tests/e2e/harness.sh and `source $H/env.sh` first", allow_module_level=True)

from jobsched.bus import Bus, Topics, decode, ensure_topics, make_consumer
from jobsched.cache import Cache
from jobsched.config import Settings
from jobsched.db import make_pool, migrate

FAST = dict(poll_interval_s=2.0, release_tick_s=0.2, retry_base_s=1.0, retry_max_s=4.0, defer_base_s=1.0, defer_max_s=2.0,
            cancel_poll_s=0.5, lease_duration_s=4, lease_renew_s=1.0, kafka_partitions=3, min_cron_interval_s=1.0,
            allow_seconds_cron=True, jwt_secret="test-secret-test-secret-test-secret", webhook_key="wk", rate_limit_write_per_min=6000)


@pytest.fixture(scope="session", autouse=True)
def _schema():
    migrate(Settings.from_env())


@pytest.fixture
def settings() -> Settings:
    """Fresh Kafka topics and consumer groups for every test (topic prefix), fast timers."""
    return Settings.from_env(topic_prefix="t" + uuid.uuid4().hex[:8], **FAST)


@pytest.fixture
def topics(settings) -> Topics:
    t = Topics(settings)
    ensure_topics(settings, t)
    return t


@pytest.fixture
def pool(settings):
    p = make_pool(settings, max_size=6)
    with p.connection() as c:
        c.execute("TRUNCATE run_events, job_runs, jobs, tenants CASCADE")
        c.execute("INSERT INTO tenants (tenant_id, namespace, max_priority) VALUES ('acme', 'tenant-acme', 101), "
                  "('lowco', 'tenant-lowco', 50)")
    yield p
    p.close()


@pytest.fixture
def cache(settings) -> Cache:
    c = Cache(settings)
    c.r.flushdb()
    return c


@pytest.fixture
def bus(settings) -> Bus:
    return Bus(settings)


class Running:
    """Run a component's blocking run() in a thread; stop it (and surface its exceptions) on exit."""

    def __init__(self, obj):
        self.obj, self.error = obj, None
        self.thread = threading.Thread(target=self._go, daemon=True, name=type(obj).__name__)

    def _go(self):
        try:
            self.obj.run()
        except BaseException as e:   # noqa: BLE001 - surfaced by the test
            self.error = e

    def __enter__(self):
        self.thread.start()
        return self.obj

    def __exit__(self, *exc):
        self.obj.stop.set()
        self.thread.join(20)
        if self.error and not exc[0]:
            raise self.error


@pytest.fixture
def running():
    return Running


def wait_for(fn, timeout=30.0, interval=0.1, what="condition"):
    deadline, last = time.time() + timeout, None
    while time.time() < deadline:
        try:
            last = fn()
            if last:
                return last
        except Exception as e:   # noqa: BLE001
            last = e
        time.sleep(interval)
    raise AssertionError(f"timed out after {timeout}s waiting for {what} (last: {last!r})")


def drain(settings, topic: str, group: str, timeout=3.0) -> list[dict]:
    c = make_consumer(settings, group, [topic])
    out, deadline = [], time.time() + timeout
    try:
        while time.time() < deadline:
            for m in c.consume(100, 0.3):
                if not m.error() and decode(m):
                    out.append(decode(m))
    finally:
        c.close()
    return out


# ---- Kubernetes ------------------------------------------------------------------------------
import subprocess  # noqa: E402

from jobsched.kube import Kube  # noqa: E402

from kubelet import Kubelet  # noqa: E402


def kubeconfig(which: str) -> str:
    return os.environ[f"JOBSCHED_TEST_KUBECONFIG_{which.upper()}"]


def kubectl(*args: str, check=True) -> str:
    r = subprocess.run(["kubectl", "--kubeconfig", kubeconfig("admin"), *args], capture_output=True, text=True)
    if check and r.returncode:
        raise RuntimeError(f"kubectl {' '.join(args)}: {r.stderr.strip()}")
    return r.stdout


@pytest.fixture
def k8s_clean():
    """Empty the tenant namespace and the executor leases before and after the test."""
    def wipe():
        kubectl("-n", "tenant-acme", "delete", "jobs,pods,configmaps", "--all", "--wait=false", "--ignore-not-found", check=False)
        kubectl("-n", "tenant-acme", "delete", "pods", "--all", "--force", "--grace-period=0", "--ignore-not-found", check=False)
        kubectl("-n", "jobsched-system", "delete", "leases", "-l", "jobsched.io/component=executor", "--ignore-not-found", check=False)
    wipe()
    yield
    wipe()


@pytest.fixture
def kubelet(k8s_clean):
    k = Kubelet(kubeconfig("admin"))
    k.start()
    yield k
    k.stop()


@pytest.fixture
def submitter_kube() -> Kube:
    return Kube(kubeconfig("submitter"))


@pytest.fixture
def watcher_kube() -> Kube:
    return Kube(kubeconfig("watcher"))


# ---- the engine: Consumer Service + Watcher + Executor, wired like production -----------------------
import json  # noqa: E402,F401
from datetime import datetime, timedelta, timezone  # noqa: E402,F401

from jobsched.consumer import ConsumerService  # noqa: E402
from jobsched.executor import Executor  # noqa: E402
from jobsched.watcher import Watcher  # noqa: E402


def job_cmd(name="j", *, type_="container", sim="success", out=None, schedule="immediate", run_at=None, cron=None,
            priority=50, max_retries=2, tenant="acme", job_id=None, version=1, timeout_s=120, args=None, next_run_at=None,
            queue_timeout_s=None, on_queue_timeout=None, max_requeues=None):
    spec = {"image": "busybox:1.36", "command": ["sh", "-c", "true"], "args": args or [],
            "env": {"SIM": sim, **({"SIM_OUT": out} if out else {})}}
    now = datetime.now(timezone.utc)
    from jobsched.schedule import next_cron
    nxt = next_run_at or (run_at if schedule == "once" else next_cron(cron, "UTC", now) if schedule == "cron" else now)
    return {"type": "job.upsert", "job_id": job_id or str(uuid.uuid4()), "tenant_id": tenant, "version": version, "base_version": None,
            "name": name, "description": "", "tags": [], "job_type": type_, "spec": spec, "schedule_kind": schedule, "cron_expr": cron,
            "timezone": "UTC", "run_at": run_at.isoformat() if run_at else None, "next_run_at": nxt.isoformat(), "status": "ACTIVE",
            "priority": priority, "max_retries": max_retries, "timeout_s": timeout_s, "retry_backoff_s": None, "queue_timeout_s": queue_timeout_s, "on_queue_timeout": on_queue_timeout, "max_requeues": max_requeues,
            "search_text": name, "actor": "test"}


class Engine:
    """All three engine services in-process, wired like production."""

    def __init__(self, settings, topics, pool, cache, bus, submitter_kube, watcher_kube, running):
        self.s, self.topics, self.pool, self.cache, self.bus = settings, topics, pool, cache, bus
        self.consumer = ConsumerService(settings, pool=pool, cache=cache, bus=bus)
        self.watcher = Watcher(settings, pool=pool, cache=cache, bus=bus, kube=watcher_kube)
        self.executor = Executor(settings, kube=submitter_kube, cache=cache, bus=bus, executor_id="ex-a")
        self._running, self._ctx = running, []

    def start(self, *which):
        for name in which or ("consumer", "watcher", "executor"):
            ctx = self._running(getattr(self, name))
            ctx.__enter__()
            self._ctx.append(ctx)
        return self

    def stop(self):
        for ctx in reversed(self._ctx):
            ctx.__exit__(None, None, None)

    def submit(self, cmd):
        self.bus.send(self.topics.state, cmd["job_id"], cmd)
        return cmd["job_id"]

    def runs(self, job_id=None):
        with self.pool.connection() as c:
            q = "SELECT * FROM job_runs" + (" WHERE job_id=%s" if job_id else "") + " ORDER BY scheduled_for"
            return c.execute(q, (job_id,) if job_id else ()).fetchall()

    def run_of(self, job_id):
        return wait_for(lambda: (self.runs(job_id) or [None])[0], what=f"a run of {job_id}")

    def wait_state(self, job_id, state, timeout=40):
        return wait_for(lambda: next((r for r in self.runs(job_id) if r["state"] == state), None), timeout, what=f"{state} run of {job_id}")


@pytest.fixture
def engine(settings, topics, pool, cache, bus, submitter_kube, watcher_kube, running, kubelet):
    e = Engine(settings, topics, pool, cache, bus, submitter_kube, watcher_kube, running)
    yield e
    e.stop()


