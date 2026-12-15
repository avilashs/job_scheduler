"""Pre-submit tenant admission: will this run fit in the tenant's ResourceQuotas right now?

Kubernetes only enforces object-count quotas when a Job is created. CPU/memory/pod quotas are checked later,
when the Job controller creates the pod, and a refusal there is retried silently, leaving a Job that sits with
no pods while its deadline runs down. Checking headroom first lets the executor *defer* the run instead (no
attempt consumed), which is the "validate tenant limits" step of the design. It is advisory, not a lock: two
executors can race for the last slot, and the loser just waits in the Job controller's backoff.
"""
from __future__ import annotations

from decimal import Decimal

from kubernetes.utils import parse_quantity

from .spark_render import container_mem, mib

Q = parse_quantity


def footprint(run: dict) -> dict[str, Decimal]:
    """What the run will request from the quota, using the same sizing the renderers use."""
    spec, t = run["spec"], run["type"]
    if t == "spark":
        factor = 0.1
        d_mem = Q(container_mem(mib(spec.get("driver_memory", "2g")), factor))
        e_mem = Q(container_mem(mib(spec.get("executor_memory", "4g")), factor))
        n, dc, ec = spec.get("num_executors", 2), spec.get("driver_cores", 1), spec.get("executor_cores", 2)
        cpu, mem = dc + n * ec, d_mem + n * e_mem
        return {"requests.cpu": Decimal(cpu), "limits.cpu": Decimal(cpu), "requests.memory": mem, "limits.memory": mem,
                "pods": Decimal(1 + n), "count/jobs.batch": Decimal(1), "configmaps": Decimal(1)}
    res = spec.get("resources", {})
    cpu, mem = Q(res.get("cpu", "500m")), Q(res.get("memory", "512Mi"))
    return {"requests.cpu": cpu, "limits.cpu": cpu, "requests.memory": mem, "limits.memory": mem,
            "pods": Decimal(1), "count/jobs.batch": Decimal(1)}


def _applies(quota, priority_classes: set[str]) -> bool:
    sel = quota.spec.scope_selector
    if not sel or not sel.match_expressions:
        return True
    for e in sel.match_expressions:
        if e.scope_name == "PriorityClass":
            vals = set(e.values or [])
            if (e.operator == "In" and not (priority_classes & vals)) or (e.operator == "NotIn" and priority_classes & vals):
                return False
    return True


def check(run: dict, quotas: list, priority_classes: set[str]) -> str | None:
    """None if the run fits, else a human-readable reason naming the quota and resource that is short."""
    need = footprint(run)
    for q in quotas:
        if not _applies(q, priority_classes):
            continue
        hard, used = q.status.hard or {}, q.status.used or {}
        for res, amount in need.items():
            if res not in hard:
                continue
            left = Q(hard[res]) - Q(used.get(res, "0"))
            if left < amount:
                return f"quota {q.metadata.name}: {res} needs {amount}, only {left} left of {Q(hard[res])}"
    return None
