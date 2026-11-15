import re
from decimal import Decimal
from types import SimpleNamespace as NS

import pytest

from jobsched.config import Settings
from jobsched.executor import job_outcome, parse_output
from jobsched.models import JobIn
from jobsched.quota import check, footprint
from jobsched.runners import render_run
from jobsched.schedule import k8s_name

S = Settings()
BASE = dict(run_id="11111111-1111-1111-1111-111111111111", job_id="22222222-2222-2222-2222-222222222222", tenant_id="acme", namespace="tenant-acme",
            name="My Job", priority=50, lane="normal", tier="standard", attempt=2, max_retries=1, timeout_s=300,
            scheduled_for="2026-11-15T00:00:00+00:00", trigger="schedule")
LABEL_VALUE = re.compile(r"^(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?$")


def render(t, spec, **kw):
    return render_run({**BASE, "type": t, "spec": JobIn(name="x", type=t, spec=spec).spec, **kw}, S, "ex-1")


SCRIPT = {"uri": "s3://my-bucket/etl/job.py", "sha256": "b" * 64, "args": ["--x", "1"], "env": {"A": "b"},
          "secret_env": [{"name": "DB_PASSWORD", "secret_name": "db", "key": "pw"}], "resources": {"cpu": "1", "memory": "1Gi"}}
CONTAINER = {"image": "busybox:1.36", "command": ["sh", "-c", "true"], "args": ["a"]}
SPARK = {"application": "/opt/spark/examples/jars/x.jar", "main_class": "org.apache.spark.examples.SparkPi", "num_executors": 3}


@pytest.mark.parametrize("t, spec", [("script", SCRIPT), ("container", CONTAINER), ("spark", SPARK)])
def test_every_rendered_object_satisfies_the_cluster_guardrails(t, spec):
    objs = render(t, spec)
    job = objs[-1]
    assert job["kind"] == "Job" and job["metadata"]["name"] == k8s_name(BASE["run_id"], 2) and job["metadata"]["namespace"] == "tenant-acme"
    js, pod = job["spec"], job["spec"]["template"]["spec"]
    assert js["backoffLimit"] == 0 and js["activeDeadlineSeconds"] == 300 and 0 < js["ttlSecondsAfterFinished"] <= 86400   # VAP jobsched-job-guardrails
    assert pod["restartPolicy"] == "Never" and pod["serviceAccountName"] in ("job-runner", "spark-driver")
    assert pod["priorityClassName"] == "jobsched-standard-driver"                                                         # VAP jobsched-tier-ceiling
    assert job["spec"]["template"]["metadata"]["labels"]["jobsched.io/managed"] == "true"
    assert {"Ignore", "FailJob"} == {r["action"] for r in js["podFailurePolicy"]["rules"]}
    labels = job["metadata"]["labels"]
    assert labels["jobsched.io/run-id"] == BASE["run_id"] and labels["jobsched.io/attempt"] == "2" and labels["jobsched.io/tenant"] == "acme"
    assert all(len(v) <= 63 and LABEL_VALUE.match(v) for v in labels.values()), labels
    for c in pod["containers"] + pod.get("initContainers", []):
        env = c.get("env", [])
        assert all(not re.search(r"PASSWORD|SECRET|TOKEN|API_?KEY", e["name"], re.I) or "valueFrom" in e for e in env), "literal secret in env"
        if t != "spark":
            assert c["securityContext"]["allowPrivilegeEscalation"] is False and c["securityContext"]["capabilities"] == {"drop": ["ALL"]}
    if t != "spark":
        assert pod["securityContext"]["runAsNonRoot"] is True and pod["securityContext"]["seccompProfile"]["type"] == "RuntimeDefault"
        assert pod["automountServiceAccountToken"] is False


def test_script_jobs_fetch_from_s3_verify_the_hash_and_pass_run_context():
    pod = render("script", SCRIPT)[0]["spec"]["template"]["spec"]
    init, main = pod["initContainers"][0], pod["containers"][0]
    env = {e["name"]: e for e in init["env"]}
    assert env["SCRIPT_URI"]["value"] == SCRIPT["uri"] and env["SCRIPT_SHA256"]["value"] == "b" * 64
    assert "aws s3 cp" in init["command"][-1] and "sha256sum -c" in init["command"][-1]
    assert main["command"] == ["python", "-u", "/scripts/job.py", "--x", "1"]
    menv = {e["name"]: e for e in main["env"]}
    assert menv["DB_PASSWORD"]["valueFrom"]["secretKeyRef"] == {"name": "db", "key": "pw"}
    assert menv["JOBSCHED_ATTEMPT"]["value"] == "2" and menv["JOBSCHED_RUN_ID"]["value"] == BASE["run_id"]
    assert main["resources"]["requests"] == main["resources"]["limits"] == {"cpu": "1", "memory": "1Gi"}          # equal: passes the LimitRange ratio caps


def test_spark_jobs_render_a_driver_job_plus_an_executor_template_and_carry_the_run_labels():
    cm, job = render("spark", SPARK)
    assert cm["kind"] == "ConfigMap" and cm["metadata"]["name"] == f"{job['metadata']['name']}-executor-template"
    pod = job["spec"]["template"]
    assert pod["spec"]["containers"][0]["name"] == "spark-driver" and pod["spec"]["serviceAccountName"] == "spark-driver"
    assert pod["metadata"]["labels"]["jobsched.io/run-id"] == BASE["run_id"] and pod["metadata"]["labels"]["spark-role"] == "driver"
    args = pod["spec"]["containers"][0]["args"]
    assert "spark.executor.instances=3" in args and "spark.kubernetes.executor.label.jobsched.io/run-id=" + BASE["run_id"] in args
    assert "priorityClassName: jobsched-standard-executor" in cm["data"]["executor-template.yaml"]


def test_tier_selects_the_priority_class():
    for tier in ("critical", "adhoc"):
        assert render("container", CONTAINER, tier=tier)[0]["spec"]["template"]["spec"]["priorityClassName"] == f"jobsched-{tier}-driver"


def test_footprints_use_the_same_sizing_as_the_renderers():
    f = footprint({**BASE, "type": "container", "spec": {"resources": {"cpu": "250m", "memory": "1Gi"}}})
    assert (f["requests.cpu"], f["requests.memory"], f["pods"], f["count/jobs.batch"]) == (Decimal("0.25"), Decimal(2**30), 1, 1)
    f = footprint({**BASE, "type": "spark", "spec": {"driver_cores": 1, "executor_cores": 2, "num_executors": 4, "driver_memory": "1g", "executor_memory": "2g"}})
    assert f["requests.cpu"] == 9 and f["pods"] == 5 and f["configmaps"] == 1 and f["requests.memory"] > 4 * 2 * 2**30


def quota(name, hard, used, scopes=None):
    sel = NS(match_expressions=[NS(scope_name="PriorityClass", operator="In", values=scopes)]) if scopes else None
    return NS(metadata=NS(name=name), spec=NS(scope_selector=sel), status=NS(hard=hard, used=used))


def test_quota_check_names_the_resource_that_is_short_and_respects_priority_scopes():
    run = {**BASE, "type": "container", "spec": {"resources": {"cpu": "2", "memory": "1Gi"}}}
    roomy = quota("compute", {"requests.cpu": "10", "pods": "5"}, {"requests.cpu": "1", "pods": "1"})
    assert check(run, [roomy], {"jobsched-standard-driver"}) is None
    tight = quota("compute", {"requests.cpu": "10", "pods": "5"}, {"requests.cpu": "9", "pods": "1"})
    why = check(run, [tight], {"jobsched-standard-driver"})
    assert "compute" in why and "requests.cpu" in why and "needs 2" in why
    full_pods = quota("compute", {"pods": "5"}, {"pods": "5"})
    assert "pods" in check(run, [full_pods], set())
    critical_only = quota("tier-critical", {"requests.cpu": "1"}, {"requests.cpu": "1"}, scopes=["jobsched-critical-driver"])
    assert check(run, [critical_only], {"jobsched-standard-driver"}) is None                 # a scoped quota ignores other tiers
    assert check(run, [critical_only], {"jobsched-critical-driver"}) is not None


def job_with(*conds):
    return NS(status=NS(conditions=[NS(type=t, status=s, reason=r, message=m) for t, s, r, m in conds]))


def test_job_conditions_map_to_outcomes():
    assert job_outcome(job_with()) == ("running", None, None)
    assert job_outcome(job_with(("Complete", "True", None, None))) == ("success", None, None)
    assert job_outcome(job_with(("Failed", "True", "BackoffLimitExceeded", "Job has reached the specified backoff limit"))) == (
        "failed", "BackoffLimitExceeded", "Job has reached the specified backoff limit")
    assert job_outcome(job_with(("Complete", "False", None, None)))[0] == "running"
    assert job_outcome(NS(status=NS(conditions=None)))[0] == "running"


def test_termination_messages_become_outputs():
    assert parse_output(None) is None and parse_output("") is None
    assert parse_output('{"rows": 3}') == {"rows": 3} and parse_output("[1, 2]") == {"value": [1, 2]}
    assert parse_output("plain text") == {"message": "plain text"}
