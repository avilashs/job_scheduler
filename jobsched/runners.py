"""Turn a run message into Kubernetes objects. Everything produced here passes the cluster guardrails
(deploy/cluster/admission-policies.yaml): job-runner/spark-driver ServiceAccounts, tier PriorityClass, restricted
Pod Security, explicit TTL / deadline / backoff, no literal secrets."""
from __future__ import annotations

from types import SimpleNamespace

from .config import Settings
from .schedule import k8s_name

SEC_POD = {"runAsNonRoot": True, "runAsUser": 65532, "runAsGroup": 65532, "fsGroup": 65532,
           "seccompProfile": {"type": "RuntimeDefault"}}
SEC_CTR = {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}}
FETCH_CMD = ('aws s3 cp "$SCRIPT_URI" /scripts/job.py --only-show-errors '
             '&& if [ -n "$SCRIPT_SHA256" ]; then echo "$SCRIPT_SHA256  /scripts/job.py" | sha256sum -c -; fi')


def labels_for(run: dict) -> dict:
    name = k8s_name(run["run_id"], run["attempt"])
    return {"jobsched.io/managed": "true", "jobsched.io/tenant": run["tenant_id"], "jobsched.io/job-id": run["job_id"],
            "jobsched.io/run-id": run["run_id"], "jobsched.io/attempt": str(run["attempt"]), "jobsched.io/lane": run["lane"],
            "jobsched.io/tier": run["tier"], "jobsched.io/attempt-id": name}


def annotations_for(run: dict, executor_id: str) -> dict:
    return {"jobsched.io/job-name": run["name"][:200], "jobsched.io/scheduled-for": run["scheduled_for"],
            "jobsched.io/trigger": run.get("trigger", "schedule"), "jobsched.io/executor": executor_id}


def _env(spec: dict, run: dict) -> list[dict]:
    env = [{"name": k, "value": v} for k, v in spec.get("env", {}).items()]
    env += [{"name": e["name"], "valueFrom": {"secretKeyRef": {"name": e["secret_name"], "key": e["key"]}}}
            for e in spec.get("secret_env", [])]
    env += [{"name": "JOBSCHED_RUN_ID", "value": run["run_id"]}, {"name": "JOBSCHED_JOB_ID", "value": run["job_id"]},
            {"name": "JOBSCHED_ATTEMPT", "value": str(run["attempt"])}, {"name": "JOBSCHED_SCHEDULED_FOR", "value": run["scheduled_for"]},
            {"name": "HOME", "value": "/tmp"}]
    return env


def _resources(r: dict) -> dict:
    req = {"cpu": r.get("cpu", "500m"), "memory": r.get("memory", "512Mi")}
    return {"requests": dict(req), "limits": dict(req)}          # equal => passes the LimitRange ratio caps


def _job(run: dict, name: str, labels: dict, annotations: dict, pod_spec: dict, main: str, s: Settings) -> dict:
    return {
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": name, "namespace": run["namespace"], "labels": labels, "annotations": annotations},
        "spec": {
            "backoffLimit": 0,                                    # retries belong to the Watcher, one counter, one audit trail
            "activeDeadlineSeconds": run["timeout_s"],
            "ttlSecondsAfterFinished": s.job_ttl_s,
            "podFailurePolicy": {"rules": [
                {"action": "Ignore", "onPodConditions": [{"type": "DisruptionTarget", "status": "True"}]},   # preemption != failure
                {"action": "FailJob", "onExitCodes": {"containerName": main, "operator": "In", "values": [42]}},  # 42 = do not retry
            ]},
            "template": {"metadata": {"labels": labels, "annotations": annotations}, "spec": pod_spec},
        },
    }


def _pod_spec(run: dict, containers: list[dict], init: list[dict] | None = None, volumes: list[dict] | None = None) -> dict:
    spec = {
        "serviceAccountName": "job-runner", "automountServiceAccountToken": False, "restartPolicy": "Never",
        "enableServiceLinks": False, "priorityClassName": f"jobsched-{run['tier']}-driver", "securityContext": SEC_POD,
        "containers": containers,
        "volumes": volumes or [{"name": "tmp", "emptyDir": {"sizeLimit": "256Mi"}}],
    }
    if init:
        spec["initContainers"] = init
    return spec


def render_script(run: dict, s: Settings, executor_id: str) -> list[dict]:
    spec, name = run["spec"], k8s_name(run["run_id"], run["attempt"])
    mounts = [{"name": "scripts", "mountPath": "/scripts"}, {"name": "tmp", "mountPath": "/tmp"}]
    init = [{"name": "fetch-script", "image": s.script_fetch_image, "command": ["sh", "-ec", FETCH_CMD],
             "env": [{"name": "SCRIPT_URI", "value": spec["uri"]}, {"name": "SCRIPT_SHA256", "value": spec.get("sha256", "")},
                     {"name": "HOME", "value": "/tmp"}, *[e for e in _env(spec, run) if e["name"].startswith("AWS_")]],
             "resources": _resources({"cpu": "100m", "memory": "128Mi"}), "securityContext": SEC_CTR, "volumeMounts": mounts}]
    main = {"name": "main", "image": spec.get("image") or s.python_image,
            "command": ["python", "-u", "/scripts/job.py", *spec.get("args", [])], "env": _env(spec, run),
            "resources": _resources(spec.get("resources", {})), "securityContext": SEC_CTR,
            "terminationMessagePolicy": "FallbackToLogsOnError",
            "volumeMounts": [{"name": "scripts", "mountPath": "/scripts", "readOnly": True}, {"name": "tmp", "mountPath": "/tmp"}]}
    pod = _pod_spec(run, [main], init, [{"name": "scripts", "emptyDir": {"sizeLimit": "64Mi"}}, {"name": "tmp", "emptyDir": {"sizeLimit": "256Mi"}}])
    return [_job(run, name, labels_for(run), annotations_for(run, executor_id), pod, "main", s)]


def render_container(run: dict, s: Settings, executor_id: str) -> list[dict]:
    spec, name = run["spec"], k8s_name(run["run_id"], run["attempt"])
    main = {"name": "main", "image": spec["image"], "env": _env(spec, run), "args": spec.get("args", []),
            "resources": _resources(spec.get("resources", {})), "securityContext": SEC_CTR,
            "terminationMessagePolicy": "FallbackToLogsOnError", "volumeMounts": [{"name": "tmp", "mountPath": "/tmp"}]}
    if spec.get("command"):
        main["command"] = spec["command"]
    return [_job(run, name, labels_for(run), annotations_for(run, executor_id), _pod_spec(run, [main]), "main", s)]


def render_spark(run: dict, s: Settings, executor_id: str) -> list[dict]:
    from .spark_render import render
    spec, name = run["spec"], k8s_name(run["run_id"], run["attempt"])
    labels = labels_for(run)
    a = SimpleNamespace(
        name=name, namespace=run["namespace"], tier=run["tier"], image=spec.get("image") or s.spark_image,
        main_class=spec.get("main_class"), driver_cores=spec.get("driver_cores", 1), driver_memory=spec.get("driver_memory", "2g"),
        executor_cores=spec.get("executor_cores", 2), executor_memory=spec.get("executor_memory", "4g"),
        num_executors=spec.get("num_executors", 2), memory_overhead_factor=0.1,
        conf=[f"{k}={v}" for k, v in spec.get("conf", {}).items()], attempt_id=labels["jobsched.io/attempt-id"], retries=0,
        timeout=run["timeout_s"], ttl=s.job_ttl_s, schedule=None, time_zone="UTC", concurrency_policy="Forbid",
        application=spec["application"], app_args=list(spec.get("args", [])),
        extra_labels={k: v for k, v in labels.items() if k != "jobsched.io/attempt-id"},
        extra_annotations=annotations_for(run, executor_id))
    return render(a)


RENDERERS = {"script": render_script, "container": render_container, "spark": render_spark}


def render_run(run: dict, s: Settings, executor_id: str = "") -> list[dict]:
    """Objects to create, in order (ConfigMap before the Job that mounts it)."""
    return RENDERERS[run["type"]](run, s, executor_id)
