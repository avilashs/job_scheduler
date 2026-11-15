"""A stand-in for the kubelet, which the test harness does not have.

It watches pods in the given namespaces and reports a terminal state chosen by the SIM environment variable of the pod's
main container: success (default) | fail | fail42 | hang. SIM_OUT is returned as the termination message. Pods
that "hang" are reported Running and stay that way until finish() is called. The Job controller, quota admission,
priority and every admission policy are the real ones.
"""
from __future__ import annotations

import datetime as dt
import threading
import time

from kubernetes import client, config


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Kubelet(threading.Thread):
    def __init__(self, kubeconfig: str, namespaces=("tenant-acme",), delay: float = 0.3):
        super().__init__(daemon=True, name="kubelet")
        cfg = client.Configuration()
        config.load_kube_config(config_file=kubeconfig, client_configuration=cfg)
        self.core = client.CoreV1Api(client.ApiClient(cfg))
        self.namespaces, self.delay = namespaces, delay
        self.stop_ev = threading.Event()
        self.seen: dict[str, str] = {}              # pod uid -> last phase we reported
        self.running: dict[str, tuple[str, str]] = {}   # hanging pods: name -> (namespace, container)
        self.started_at: dict[str, float] = {}      # pod name -> time we saw it
        self.sim_override: dict[str, str] = {}      # pod-name prefix -> SIM, set by tests when the spec cannot say

    def _patch(self, ns, name, container, phase, exit_code=None, message=None):
        st = {"name": container, "ready": phase == "Running", "restartCount": 0, "image": "x", "imageID": "x"}
        if phase == "Running":
            st["state"] = {"running": {"startedAt": now()}}
        else:
            st["state"] = {"terminated": {"exitCode": exit_code, "reason": "Completed" if exit_code == 0 else "Error",
                                          "message": message or "", "startedAt": now(), "finishedAt": now()}}
        body = {"status": {"phase": phase, "containerStatuses": [st]}}
        self.core.patch_namespaced_pod_status(name, ns, body, _content_type="application/merge-patch+json")

    def finish(self, pod_name: str, outcome: str = "success", message: str | None = None):
        ns, container = self.running.pop(pod_name)
        code = {"success": 0, "fail": 1, "fail42": 42}[outcome]
        self._patch(ns, pod_name, container, "Succeeded" if code == 0 else "Failed", code, message)

    def pods(self):
        out = []
        for ns in self.namespaces:
            out += self.core.list_namespaced_pod(ns).items
        return out

    def run(self):
        while not self.stop_ev.is_set():
            try:
                for pod in self.pods():
                    uid = pod.metadata.uid
                    if self.seen.get(uid) in ("done", "hang") or pod.metadata.deletion_timestamp:
                        continue
                    main = next((c for c in pod.spec.containers if c.name in ("main", "spark-driver")), None)
                    if main is None:
                        continue
                    env = {e.name: e.value for e in (main.env or []) if e.value is not None}
                    sim = env.get("SIM", "success")
                    started = self.started_at.setdefault(pod.metadata.name, time.time())
                    if time.time() - started < self.delay:
                        continue
                    ns, name = pod.metadata.namespace, pod.metadata.name
                    if sim == "hang":
                        self._patch(ns, name, main.name, "Running")
                        self.running[name] = (ns, main.name)
                        self.seen[uid] = "hang"
                    else:
                        code = {"success": 0, "fail": 1, "fail42": 42}[sim]
                        self._patch(ns, name, main.name, "Succeeded" if code == 0 else "Failed", code, env.get("SIM_OUT") or ("boom" if code else ""))
                        self.seen[uid] = "done"
            except Exception:   # noqa: BLE001 - the harness must keep going
                pass
            self.stop_ev.wait(0.15)

    def stop(self):
        self.stop_ev.set()
        self.join(5)
