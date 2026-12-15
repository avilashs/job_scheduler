"""The whole pipeline from the architecture diagram: API -> Consumer Service -> Job DB; Watcher -> Redis schedule -> Kafka
priority lanes -> Job Consumer -> Executor -> Kubernetes Job; retry/dead topics; cancel via Redis; heartbeats.
Real Kafka, Redis, PostgreSQL and a real Kubernetes API server (Job controller, quotas, admission policies)."""
import json
import time
import uuid
from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import jwt
import pytest
from fastapi.testclient import TestClient

from jobsched.api import create_app
from jobsched.events import build_run
from jobsched.executor import Executor
from jobsched.watcher import Watcher
from kubelet import Kubelet

from conftest import drain, job_cmd, kubeconfig, kubectl, wait_for


# ---- priority lanes ------------------------------------------------------------------------------
def test_priority_lanes_urgent_first_then_weighted_100_10_1(settings, topics, pool, cache, bus, submitter_kube, watcher_kube, running, kubelet):
    """17 runs are waiting in the four lanes before the executor starts; with ONE slot the start order shows the policy."""
    from conftest import Engine
    e = Engine(replace(settings, max_concurrent=1), topics, pool, cache, bus, submitter_kube, watcher_kube, running)
    far = datetime.now(timezone.utc) + timedelta(days=3650)
    e.start("consumer")
    jid = e.submit(job_cmd("backlog", schedule="once", run_at=far))
    wait_for(lambda: pool.connection().__enter__().execute("SELECT 1 FROM jobs").fetchone(), what="job row")
    with pool.connection() as c:
        row = c.execute("SELECT * FROM jobs WHERE job_id=%s", (jid,)).fetchone()
    base = datetime.now(timezone.utc)
    plan = [("low", 10, 5), ("normal", 50, 5), ("high", 80, 5), ("urgent", 101, 2)]          # published in the WORST order
    n = 0
    for lane, prio, count in plan:
        for _ in range(count):
            run = build_run({**row, "priority": prio, "job_id": str(row["job_id"])}, {"namespace": "tenant-acme"}, base + timedelta(milliseconds=n))
            bus.send(topics.run(lane), run["run_id"], run)
            n += 1
    e.start("executor")
    wait_for(lambda: len([r for r in e.runs(jid) if r["state"] == "SUCCESS"]) == 17, 120, what="all 17 runs")
    order = [r["lane"] for r in sorted(e.runs(jid), key=lambda r: r["started_at"])]
    e.stop()
    assert order[:2] == ["urgent"] * 2, order                      # strict priority
    assert order[2:7] == ["high"] * 5, order                       # weight 100 beats 10 and 1
    assert Counter(order) == {"urgent": 2, "high": 5, "normal": 5, "low": 5}
    assert order[7:12] == ["normal"] * 5 and order[12:] == ["low"] * 5, order   # 10:1, and nothing starves
    # the same priority decides the Kubernetes PriorityClass of the Job that was actually created (who gets capacity under contention)
    items = json.loads(kubectl("-n", "tenant-acme", "get", "jobs", "-o", "json"))["items"]
    by_lane = {}
    for i in items:
        by_lane.setdefault(i["metadata"]["labels"]["jobsched.io/lane"], set()).add(i["spec"]["template"]["spec"]["priorityClassName"])
    assert by_lane == {"urgent": {"jobsched-critical-driver"}, "high": {"jobsched-critical-driver"},
                       "normal": {"jobsched-standard-driver"}, "low": {"jobsched-adhoc-driver"}}, by_lane


# ---- tenant quota: defer, do not fail --------------------------------------------------------------
@pytest.fixture
def tiny_tenant(pool):
    kubectl("create", "namespace", "tenant-tiny", check=False)
    kubectl("label", "namespace", "tenant-tiny", "jobsched.io/tenant=tiny", "jobsched.io/max-tier=standard",
            "pod-security.kubernetes.io/enforce=restricted", "--overwrite")
    kubectl("-n", "tenant-tiny", "create", "serviceaccount", "job-runner", check=False)
    kubectl("-n", "tenant-tiny", "create", "rolebinding", "jobsched-submitter", "--clusterrole=jobsched-submitter",
            "--serviceaccount=jobsched-system:jobsched-submitter", check=False)
    kubectl("-n", "tenant-tiny", "apply", "-f", "-", check=False) if False else None
    quota = {"apiVersion": "v1", "kind": "ResourceQuota", "metadata": {"name": "compute", "namespace": "tenant-tiny"},
             "spec": {"hard": {"requests.cpu": "1", "limits.cpu": "1", "requests.memory": "2Gi", "limits.memory": "2Gi", "pods": "5", "count/jobs.batch": "10"}}}
    import subprocess
    subprocess.run(["kubectl", "--kubeconfig", kubeconfig("admin"), "apply", "-f", "-"], input=json.dumps(quota), text=True, check=True, capture_output=True)
    with pool.connection() as c:
        c.execute("INSERT INTO tenants (tenant_id, namespace) VALUES ('tiny', 'tenant-tiny') ON CONFLICT DO NOTHING")
    yield
    kubectl("delete", "namespace", "tenant-tiny", "--wait=false", "--ignore-not-found", check=False)


def test_a_tenant_over_quota_is_deferred_without_burning_a_retry(engine, settings, tiny_tenant, kubelet):
    kubelet.namespaces = ("tenant-acme", "tenant-tiny")
    heavy = {"cpu": "600m", "memory": "512Mi"}
    engine.start()
    a = job_cmd("holds-the-quota", sim="hang", tenant="tiny")
    a["spec"]["resources"] = heavy
    engine.submit(a)
    wait_for(lambda: kubectl("-n", "tenant-tiny", "get", "resourcequota", "compute", "-o", "jsonpath={.status.used.requests\\.cpu}").strip() == "600m", 30, what="quota usage")
    time.sleep(2.5)                                                   # the executor caches quota status for 2s
    b = job_cmd("must-wait", tenant="tiny")
    b["spec"]["resources"] = heavy
    jb = engine.submit(b)
    time.sleep(6)                                                     # several deferral rounds (1s backoff in the test config)
    rb = engine.runs(jb)
    assert rb and rb[0]["state"] == "QUEUED" and rb[0]["attempt"] == 1, rb          # waiting, not failed, no attempt used
    assert kubectl("-n", "tenant-tiny", "get", "jobs", "-o", "name").split() == [kubectl("-n", "tenant-tiny", "get", "jobs", "-o", "name").split()[0]]   # only A exists
    kubelet.finish(next(n for n, (ns, _) in kubelet.running.items() if ns == "tenant-tiny"), "success")   # A finishes -> quota is free
    done = engine.wait_state(jb, "SUCCESS", 60)
    assert done["attempt"] == 1 and done["error"] is None


# ---- two watchers, repeated cron: no duplicates, failover ------------------------------------------
def test_two_watchers_fire_a_cron_job_exactly_once_per_tick_and_survive_a_leader_loss(settings, topics, pool, cache, bus, submitter_kube, watcher_kube, running, kubelet):
    from conftest import Engine
    e = Engine(settings, topics, pool, cache, bus, submitter_kube, watcher_kube, running)
    second = Watcher(settings, pool=pool, cache=cache, bus=bus, kube=watcher_kube)
    e.start("consumer", "watcher", "executor")
    with running(second):
        jid = e.submit(job_cmd("tick", schedule="cron", cron="* * * * * */2", max_retries=0))
        wait_for(lambda: len(e.runs(jid)) >= 3, 40, what="three ticks")
        first_leader = e.watcher if e.watcher.leader.has else second
        first_leader.stop.set()                                       # the leader dies; the other must take over
        n = len(e.runs(jid))
        wait_for(lambda: len(e.runs(jid)) >= n + 3, 40, what="ticks after failover")
    runs = e.runs(jid)
    e.stop()
    sched = [r["scheduled_for"] for r in runs]
    assert len(set(sched)) == len(sched), "a tick produced two runs"
    assert all(r["attempt"] == 1 for r in runs)
    gaps = {round((b - a).total_seconds()) for a, b in zip(sched, sched[1:])}
    assert all(g % 2 == 0 and g <= 12 for g in gaps), (gaps, [x.isoformat() for x in sched])
    assert all(g % 2 == 0 and g <= 12 for g in gaps), gaps          # ticks stay on the 2s grid (some are skipped while the leader changes)
    jobs = kubectl("-n", "tenant-acme", "get", "jobs", "-o", "name").split()
    assert len(jobs) == len(runs), (len(jobs), len(runs))           # exactly one Kubernetes Job per run: no duplicate execution


# ---- the API in front of everything --------------------------------------------------------------
@pytest.fixture
def stack(settings, topics, pool, cache, bus, submitter_kube, watcher_kube, running, kubelet):
    from conftest import Engine
    e = Engine(settings, topics, pool, cache, bus, submitter_kube, watcher_kube, running)
    app = create_app(settings, pool=pool, cache=cache, bus=bus)
    e.start()
    with TestClient(app) as client:
        client.h = lambda tenant="acme", roles=("submitter",): {"Authorization": "Bearer " + jwt.encode(
            {"sub": "alice", "tenant": tenant, "roles": list(roles), "aud": "jobsched", "exp": int(time.time()) + 300}, settings.jwt_secret, algorithm="HS256")}
        client.engine = e
        yield client
    e.stop()


def run_state(stack, run_id):
    r = stack.get(f"/v1/runs/{run_id}", headers=stack.h())
    return r.json() if r.status_code == 200 else {}


def test_all_three_job_types_run_through_the_api(stack):
    jobs = {
        "script": {"name": "etl-script", "type": "script", "priority": 40,
                   "spec": {"uri": "s3://acme-scripts/etl/daily.py", "sha256": "a" * 64, "args": ["--date", "2026-11-14"], "env": {"SIM": "success", "SIM_OUT": '{"rows": 3}'},
                            "secret_env": [{"name": "DB_PASSWORD", "secret_name": "etl-db", "key": "password"}]}},
        "container": {"name": "etl-container", "type": "container", "priority": 50, "spec": {"image": "busybox:1.36", "command": ["sh", "-c", "true"], "env": {"SIM": "success"}}},
        "spark": {"name": "pi", "type": "spark", "priority": 60,
                  "spec": {"application": "/opt/spark/examples/jars/spark-examples_2.12-3.5.3.jar", "main_class": "org.apache.spark.examples.SparkPi",
                           "args": ["100"], "num_executors": 2, "executor_cores": 1, "executor_memory": "1g", "driver_memory": "1g"}},
    }
    ids = {t: stack.post("/v1/jobs", json=body, headers=stack.h()).json() for t, body in jobs.items()}
    for t, r in ids.items():
        assert "run_id" in r, (t, r)
    for t, r in ids.items():
        wait_for(lambda: run_state(stack, r["run_id"]).get("state") == "SUCCESS", 60, what=f"{t} run to succeed")
    script = run_state(stack, ids["script"]["run_id"])
    assert script["output"] == {"rows": 3} and [e["state"] for e in script["timeline"]] == ["QUEUED", "RUNNING", "SUCCESS"]
    # what was actually created: script = init container fetching from S3 + python; spark = driver Job + executor-template ConfigMap
    sj = json.loads(kubectl("-n", "tenant-acme", "get", "job", script["k8s_name"], "-o", "json"))
    pod = sj["spec"]["template"]["spec"]
    assert pod["initContainers"][0]["name"] == "fetch-script" and pod["serviceAccountName"] == "job-runner"
    assert {e["name"]: e.get("valueFrom") for e in pod["containers"][0]["env"]}["DB_PASSWORD"]["secretKeyRef"]["name"] == "etl-db"
    assert pod["priorityClassName"] == "jobsched-adhoc-driver" or pod["priorityClassName"] == "jobsched-standard-driver"
    spark = run_state(stack, ids["spark"]["run_id"])
    assert kubectl("-n", "tenant-acme", "get", "configmap", f"{spark['k8s_name']}-executor-template", "-o", "name").strip()
    spark_job = json.loads(kubectl("-n", "tenant-acme", "get", "job", spark["k8s_name"], "-o", "json"))
    assert spark_job["spec"]["template"]["spec"]["priorityClassName"] == "jobsched-standard-driver"
    assert spark_job["spec"]["template"]["spec"]["containers"][0]["name"] == "spark-driver"


def test_manual_event_and_webhook_triggers_each_start_exactly_one_run_per_key(stack, settings, topics, bus):
    spec = {"image": "busybox:1.36", "command": ["sh", "-c", "true"], "env": {"SIM": "success"}}
    jid = stack.post("/v1/jobs", json={"name": "on-demand", "type": "container", "spec": spec,
                                       "schedule": {"kind": "once", "run_at": "2099-01-01T00:00:00Z"}}, headers=stack.h()).json()["job_id"]
    wait_for(lambda: stack.get(f"/v1/jobs/{jid}", headers=stack.h()).json()["persisted"], 20, what="job persisted")
    a = stack.post(f"/v1/jobs/{jid}/trigger", headers={**stack.h(), "Idempotency-Key": "k1"}).json()
    b = stack.post(f"/v1/jobs/{jid}/trigger", headers={**stack.h(), "Idempotency-Key": "k1"}).json()
    assert a["run_id"] == b["run_id"]
    bus.send(topics.triggers, jid, {"tenant_id": "acme", "job_id": jid, "key": "evt-9"})
    bus.send(topics.triggers, jid, {"tenant_id": "acme", "job_id": jid, "key": "evt-9"})            # replayed event
    bus.send(topics.triggers, jid, {"tenant_id": "lowco", "job_id": jid, "key": "evt-10"})          # another tenant's id: ignored
    wait_for(lambda: len([r for r in stack.engine.runs(jid) if r["state"] == "SUCCESS"]) == 2, 60, what="two runs")
    time.sleep(2)
    runs = stack.engine.runs(jid)
    assert sorted(r["trigger"] for r in runs) == ["event", "manual"], [(r["trigger"], r["state"]) for r in runs]


def test_failures_dead_letters_and_cancel_are_visible_and_controllable_through_the_api(stack, settings, topics):
    bad = stack.post("/v1/jobs", json={"name": "always-fails", "type": "container", "max_retries": 1,
                                       "spec": {"image": "busybox:1.36", "env": {"SIM": "fail"}}}, headers=stack.h()).json()
    wait_for(lambda: run_state(stack, bad["run_id"]).get("state") == "FAILED", 60, what="dead letter")
    dead = stack.get("/v1/runs", params={"dead": "true"}, headers=stack.h()).json()["items"]
    assert [d["run_id"] for d in dead] == [bad["run_id"]] and dead[0]["retries_used"] == 1 and "exit code 1" in dead[0]["error"]
    assert stack.get("/v1/runs", params={"dead": "true"}, headers=stack.h(tenant="lowco")).json()["items"] == []
    assert len(drain(settings, topics.dead, "t-dead-api")) == 1

    hang = stack.post("/v1/jobs", json={"name": "runs-forever", "type": "container", "spec": {"image": "busybox:1.36", "env": {"SIM": "hang"}}}, headers=stack.h()).json()
    wait_for(lambda: run_state(stack, hang["run_id"]).get("state") == "RUNNING", 40, what="running")
    assert stack.post(f"/v1/runs/{hang['run_id']}/cancel", headers=stack.h(roles=("viewer",))).status_code == 403
    assert stack.post(f"/v1/runs/{hang['run_id']}/cancel", headers=stack.h()).status_code == 202
    wait_for(lambda: run_state(stack, hang["run_id"]).get("state") == "CANCELLED", 40, what="cancelled")
    assert stack.post(f"/v1/runs/{hang['run_id']}/cancel", headers=stack.h()).status_code == 409          # already finished
    assert run_state(stack, hang["run_id"])["timeline"][-1]["state"] == "CANCELLED"
