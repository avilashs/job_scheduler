"""Thin Kubernetes client: classified errors, one label-filtered Job watch, and executor heartbeat Leases."""
from __future__ import annotations

import datetime as dt
import json
import logging
import os
import threading
import time

import urllib3
from kubernetes import client, config, watch
from kubernetes.client.rest import ApiException

log = logging.getLogger("jobsched.kube")
LEASE_LABEL = "jobsched.io/component"
REQ_TIMEOUT = 30          # seconds: a stalled apiserver must never freeze the executor loop


class KubeError(Exception):
    """kind: exists | quota | rejected | transient"""

    def __init__(self, kind: str, message: str):
        super().__init__(message)
        self.kind, self.message = kind, message


def _message(e: ApiException) -> str:
    try:
        return json.loads(e.body).get("message", str(e.reason))
    except (TypeError, ValueError, AttributeError):
        return f"{e.status} {e.reason}"


def classify(e: Exception) -> KubeError:
    if isinstance(e, ApiException):
        msg = _message(e)
        if e.status == 409:
            return KubeError("exists", msg)
        if e.status == 403 and "exceeded quota" in msg:
            return KubeError("quota", msg)
        if e.status in (400, 403, 404, 422):       # admission policy, RBAC, missing namespace, invalid object
            return KubeError("rejected", msg)
        return KubeError("transient", msg)
    return KubeError("transient", f"{type(e).__name__}: {e}")


def now_micro() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class Kube:
    def __init__(self, kubeconfig: str | None = None):
        if kubeconfig:
            cfg = client.Configuration()
            config.load_kube_config(config_file=kubeconfig, client_configuration=cfg)
        elif os.environ.get("KUBERNETES_SERVICE_HOST"):
            cfg = client.Configuration()
            config.load_incluster_config(client_configuration=cfg)
        else:
            cfg = client.Configuration()
            config.load_kube_config(client_configuration=cfg)
        self.api = client.ApiClient(cfg)
        self.batch, self.core, self.coord = client.BatchV1Api(self.api), client.CoreV1Api(self.api), client.CoordinationV1Api(self.api)

    # -- objects ----------------------------------------------------------------------------
    def create(self, obj: dict) -> None:
        ns = obj["metadata"]["namespace"]
        try:
            if obj["kind"] == "Job":
                self.batch.create_namespaced_job(ns, obj, _request_timeout=REQ_TIMEOUT)
            elif obj["kind"] == "ConfigMap":
                self.core.create_namespaced_config_map(ns, obj, _request_timeout=REQ_TIMEOUT)
            else:
                raise ValueError(f"unsupported kind {obj['kind']}")
        except (ApiException, urllib3.exceptions.HTTPError, OSError) as e:
            raise classify(e) from e

    def get_job(self, ns: str, name: str):
        try:
            return self.batch.read_namespaced_job(name, ns, _request_timeout=REQ_TIMEOUT)
        except ApiException as e:
            if e.status == 404:
                return None
            raise classify(e) from e

    def delete_job(self, ns: str, name: str) -> bool:
        try:
            self.batch.delete_namespaced_job(name, ns, propagation_policy="Foreground", _request_timeout=REQ_TIMEOUT)
            return True
        except ApiException as e:
            if e.status == 404:
                return False
            raise classify(e) from e

    def delete_configmap(self, ns: str, name: str) -> None:
        try:
            self.core.delete_namespaced_config_map(name, ns, _request_timeout=REQ_TIMEOUT)
        except ApiException as e:
            if e.status != 404:
                log.warning("delete configmap %s/%s: %s", ns, name, _message(e))

    def pod_result(self, ns: str, job_name: str) -> dict:
        """What the job's pod reported: exit code, reason and the termination message (small outputs go there)."""
        try:
            pods = self.core.list_namespaced_pod(ns, label_selector=f"job-name={job_name}", _request_timeout=REQ_TIMEOUT).items
        except ApiException:
            return {}
        for pod in sorted(pods, key=lambda p: p.metadata.creation_timestamp, reverse=True):
            for cs in (pod.status.container_statuses or []):
                t = cs.state.terminated if cs.state else None
                if t is not None and cs.name in ("main", "spark-driver"):
                    return {"exit_code": t.exit_code, "reason": t.reason, "message": t.message}
        return {}

    def quotas(self, ns: str) -> list:
        try:
            return self.core.list_namespaced_resource_quota(ns, _request_timeout=REQ_TIMEOUT).items
        except ApiException as e:
            raise classify(e) from e

    # -- one watch for all managed Jobs -------------------------------------------------------
    def watch_jobs(self, handler, stop: threading.Event, selector: str = "jobsched.io/managed=true") -> None:
        """Cluster-wide, label-filtered, resumable. Reconnects forever; a re-list (after 410 Gone) replays current
        state as ADDED events, so anything missed while disconnected is caught up."""
        rv = None
        while not stop.is_set():
            try:
                kw = {"label_selector": selector, "timeout_seconds": 240, "_request_timeout": 300}
                if rv:
                    kw["resource_version"] = rv
                for ev in watch.Watch().stream(self.batch.list_job_for_all_namespaces, **kw):
                    if stop.is_set():
                        return
                    obj = ev["object"]
                    rv = obj.metadata.resource_version
                    handler(ev["type"], obj)
            except ApiException as e:
                if e.status == 410:
                    rv = None
                else:
                    log.warning("job watch: %s", _message(e))
                    stop.wait(2)
            except Exception as e:   # noqa: BLE001 - the watch must survive anything
                log.warning("job watch error: %s: %s", type(e).__name__, e)
                rv = None
                stop.wait(2)

    # -- heartbeats (executor liveness) --------------------------------------------------------
    def renew_lease(self, ns: str, name: str, duration_s: int, holder: str) -> None:
        body = {"spec": {"renewTime": now_micro(), "leaseDurationSeconds": duration_s, "holderIdentity": holder}}
        try:
            self.coord.patch_namespaced_lease(name, ns, body, _content_type="application/merge-patch+json", _request_timeout=REQ_TIMEOUT)
        except ApiException as e:
            if e.status != 404:
                raise
            now = now_micro()
            self.coord.create_namespaced_lease(ns, {
                "apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
                "metadata": {"name": name, "labels": {LEASE_LABEL: "executor"}},
                "spec": {"holderIdentity": holder, "leaseDurationSeconds": duration_s, "acquireTime": now, "renewTime": now}},
                                              _request_timeout=REQ_TIMEOUT)

    def list_leases(self, ns: str) -> list:
        return self.coord.list_namespaced_lease(ns, label_selector=f"{LEASE_LABEL}=executor", _request_timeout=REQ_TIMEOUT).items

    def delete_lease(self, ns: str, name: str) -> None:
        try:
            self.coord.delete_namespaced_lease(name, ns, _request_timeout=REQ_TIMEOUT)
        except ApiException as e:
            if e.status != 404:
                raise
