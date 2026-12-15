"""The four deployable components as real OS processes (python -m jobsched ...), configured only through environment
variables, exactly as the container images run them."""
import os
import signal
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path

import httpx
import jwt
import pytest

from conftest import kubeconfig, kubectl, wait_for

ROOT = Path(__file__).resolve().parents[2]


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Proc:
    def __init__(self, name, env, log_dir):
        self.name = name
        self.log = open(log_dir / f"{name}.log", "w")
        self.p = subprocess.Popen([sys.executable, "-m", "jobsched", name], cwd=ROOT, env=env, stdout=self.log, stderr=subprocess.STDOUT)

    def stop(self, sig=signal.SIGTERM, timeout=30):
        if self.p.poll() is None:
            self.p.send_signal(sig)
        try:
            return self.p.wait(timeout)
        finally:
            self.log.close()


def test_the_four_components_run_as_separate_processes_and_shut_down_cleanly(tmp_path, kubelet):
    prefix, api_port = "p" + uuid.uuid4().hex[:8], free_port()
    base = {**os.environ, "JOBSCHED_TOPIC_PREFIX": prefix, "JOBSCHED_POLL_INTERVAL_S": "2", "JOBSCHED_RELEASE_TICK_S": "0.2",
            "JOBSCHED_KAFKA_PARTITIONS": "3", "JOBSCHED_JWT_SECRET": "proc-secret-proc-secret-proc-secret-xx", "JOBSCHED_LEASE_DURATION_S": "6",
            "JOBSCHED_LEASE_RENEW_S": "1", "JOBSCHED_CANCEL_POLL_S": "0.5", "JOBSCHED_LOG_LEVEL": "INFO", "PYTHONPATH": str(ROOT)}
    from jobsched.config import Settings
    from jobsched.db import make_pool, migrate
    s = Settings.from_env()
    migrate(s)
    pool = make_pool(s)
    with pool.connection() as c:
        c.execute("TRUNCATE run_events, job_runs, jobs, tenants CASCADE")
        c.execute("INSERT INTO tenants (tenant_id, namespace) VALUES ('acme', 'tenant-acme')")
    pool.close()
    import redis
    redis.Redis.from_url(s.redis_url).flushdb()
    api_metrics = free_port()
    ports = {n: free_port() for n in ("consumer", "watcher", "executor")}
    procs = {
        "consumer": Proc("consumer", {**base, "JOBSCHED_METRICS_PORT": str(ports["consumer"])}, tmp_path),
        "watcher": Proc("watcher", {**base, "JOBSCHED_METRICS_PORT": str(ports["watcher"]), "KUBECONFIG": kubeconfig("watcher")}, tmp_path),
        "executor": Proc("executor", {**base, "JOBSCHED_METRICS_PORT": str(ports["executor"]), "KUBECONFIG": kubeconfig("submitter"),
                                      "JOBSCHED_EXECUTOR_ID": "proc-ex"}, tmp_path),
        "api": Proc("api", {**base, "PORT": str(api_port), "JOBSCHED_METRICS_PORT": str(api_metrics)}, tmp_path),
    }
    codes = {}
    try:
        url = f"http://127.0.0.1:{api_port}"
        wait_for(lambda: httpx.get(f"{url}/readyz").status_code == 200, 60, 0.3, "the API to be ready")
        tok = jwt.encode({"sub": "alice", "tenant": "acme", "roles": ["submitter"], "aud": "jobsched", "exp": int(time.time()) + 300}, base["JOBSCHED_JWT_SECRET"], algorithm="HS256")
        h = {"Authorization": f"Bearer {tok}"}
        body = {"name": "via-processes", "type": "container", "spec": {"image": "busybox:1.36", "env": {"SIM": "success", "SIM_OUT": '{"ok": true}'}}}
        r = httpx.post(f"{url}/v1/jobs", json=body, headers=h)
        assert r.status_code == 202, r.text
        run_id = r.json()["run_id"]
        done = wait_for(lambda: (lambda j: j if j.get("state") == "SUCCESS" else None)(httpx.get(f"{url}/v1/runs/{run_id}", headers=h).json()), 90, 0.5, "the run to succeed")
        assert done["output"] == {"ok": True} and done["executor_id"] == "proc-ex"
        # every component exposes Prometheus metrics, with the counters that matter moving
        m = lambda comp: httpx.get(f"http://127.0.0.1:{ports[comp]}/metrics").text
        assert 'jobsched_runs_published_total{lane="normal"} 1.0' in m("watcher")
        assert 'jobsched_runs_started_total{lane="normal",type="container"} 1.0' in m("executor")
        assert "jobsched_consumer_batch_size_count" in m("consumer")
        assert "jobsched_jobs_submitted_total" in httpx.get(f"http://127.0.0.1:{api_metrics}/metrics").text
        assert httpx.get(f"{url}/metrics").status_code == 404 and httpx.get(f"{url}/docs").status_code == 404   # not on the public port
        assert wait_for(lambda: kubectl("-n", "jobsched-system", "get", "lease", "jobsched-executor-proc-ex", "-o", "name").strip(), 10, what="the executor's heartbeat lease")
        # graceful shutdown: SIGTERM exits 0, and the executor removes its lease so the Watcher can adopt its runs at once
        codes["executor"] = procs["executor"].stop()
        assert kubectl("-n", "jobsched-system", "get", "lease", "jobsched-executor-proc-ex", "--ignore-not-found", "-o", "name").strip() == ""
    finally:
        for n in ("api", "watcher", "consumer"):
            codes[n] = procs[n].stop()
        if procs["executor"].p.poll() is None:
            codes["executor"] = procs["executor"].stop()
    # uvicorn finishes its graceful shutdown and then re-raises SIGTERM, so the API reports the signal (-15) instead of 0
    assert codes.pop("api") in (0, -signal.SIGTERM)
    assert "Application shutdown complete" in (tmp_path / "api.log").read_text()
    assert codes == {"executor": 0, "watcher": 0, "consumer": 0}, {n: (c, (tmp_path / f"{n}.log").read_text()[-600:]) for n, c in codes.items() if c != 0}
