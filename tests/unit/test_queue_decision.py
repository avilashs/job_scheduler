from dataclasses import replace

import pytest

from jobsched.config import Settings
from jobsched.watcher import queue_decision

S = Settings()          # defaults: action=requeue, max_requeues=3


def row(**kw):
    return {"on_queue_timeout": None, "max_requeues": None, "run_requeues": 0, **kw}


def test_by_default_a_stale_run_is_requeued_until_the_limit_then_expires():
    assert [queue_decision(row(run_requeues=n), S) for n in range(5)] == ["requeue", "requeue", "requeue", "expire", "expire"]


def test_job_settings_override_the_platform_defaults():
    assert queue_decision(row(on_queue_timeout="expire"), S) == "expire"                    # job says: never requeue
    assert queue_decision(row(max_requeues=0), S) == "expire"                               # zero requeues allowed
    assert queue_decision(row(max_requeues=10, run_requeues=9), S) == "requeue"
    assert queue_decision(row(max_requeues=10, run_requeues=10), S) == "expire"
    assert queue_decision(row(on_queue_timeout="requeue"), replace(S, queue_timeout_action="expire")) == "requeue"
    assert queue_decision(row(), replace(S, queue_timeout_action="expire")) == "expire"     # platform default applies when the job is silent
