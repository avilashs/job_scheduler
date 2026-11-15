import time
from types import SimpleNamespace as NS

import pytest
from kubernetes.client.rest import ApiException

from jobsched.kube import KubeError, classify
from jobsched.config import Settings


def api_error(status, message=""):
    import json
    return ApiException(status=status, reason="x", http_resp=NS(status=status, reason="x", data=json.dumps({"message": message}).encode(), getheaders=lambda: {}, headers={}))


def test_kubernetes_errors_are_classified_so_the_executor_can_choose_defer_fail_or_retry():
    assert classify(api_error(409, "already exists")).kind == "exists"
    assert classify(api_error(403, 'jobs.batch "x" is forbidden: exceeded quota: compute, requested: count/jobs.batch=1')).kind == "quota"
    for status in (400, 403, 404, 422):
        assert classify(api_error(status, "denied request: driver must run as ServiceAccount")).kind == "rejected"
    for status in (429, 500, 503):
        assert classify(api_error(status)).kind == "transient"
    assert classify(ConnectionResetError("reset")).kind == "transient"


def test_settings_come_from_the_environment_with_types():
    s = Settings.from_env({"JOBSCHED_POLL_INTERVAL_S": "5", "JOBSCHED_MAX_CONCURRENT": "7", "JOBSCHED_ALLOW_SECONDS_CRON": "true",
                           "JOBSCHED_TOPIC_PREFIX": "x", "UNRELATED": "1"})
    assert (s.poll_interval_s, s.max_concurrent, s.allow_seconds_cron, s.topic_prefix) == (5.0, 7, True, "x")
    assert Settings().lookahead == 31.0 and Settings(poll_interval_s=2).lookahead == 4.0
