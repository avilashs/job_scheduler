"""Job Service + Job Search Service + gateway concerns, against real Postgres/Redis/Kafka (consumer persists the writes)."""
import hashlib
import hmac
import time
import uuid
from datetime import datetime, timedelta, timezone

import jwt
import pytest
from fastapi.testclient import TestClient

from jobsched.api import create_app
from jobsched.consumer import ConsumerService

from conftest import wait_for

SPEC = {"image": "busybox:1.36", "command": ["sh", "-c", "echo hi"]}


def job(name="nightly-report", **kw):
    return {"name": name, "type": "container", "spec": SPEC, **kw}


@pytest.fixture
def api(settings, topics, pool, cache, bus, running):
    app = create_app(settings, pool=pool, cache=cache, bus=bus)
    consumer = ConsumerService(settings, pool=pool, cache=cache, bus=bus)
    with running(consumer), TestClient(app) as client:
        client.consumer = consumer

        def token(tenant="acme", roles=("submitter",), sub="alice", aud="jobsched", ttl=300, key=None):
            return jwt.encode({"sub": sub, "tenant": tenant, "roles": list(roles), "aud": aud, "exp": int(time.time()) + ttl},
                              key or settings.jwt_secret, algorithm="HS256")

        client.token = token
        client.h = lambda **kw: {"Authorization": f"Bearer {token(**kw)}"}
        yield client


def persisted(api, job_id, **kw):
    return wait_for(lambda: api.get(f"/v1/jobs/{job_id}", headers=api.h(**kw)).json().get("persisted") is True, 20, what="job persisted")


# ---- authentication / authorization ---------------------------------------------------------------
def test_requests_without_a_valid_token_are_rejected(api, settings):
    assert api.get("/v1/jobs").status_code == 401
    assert api.get("/v1/jobs", headers={"Authorization": "Bearer nonsense"}).status_code == 401
    assert api.get("/v1/jobs", headers=api.h(aud="somebody-else")).status_code == 401
    assert api.get("/v1/jobs", headers=api.h(ttl=-10)).status_code == 401                       # expired
    assert api.get("/v1/jobs", headers={"Authorization": "Bearer " + api.token(key="x" * 40)}).status_code == 401   # wrong key
    assert api.get("/healthz").status_code == 200                                              # probes need no token


def test_viewers_cannot_write_and_unknown_tenants_are_refused(api):
    assert api.post("/v1/jobs", json=job(), headers=api.h(roles=("viewer",))).status_code == 403
    assert api.get("/v1/jobs", headers=api.h(roles=("viewer",))).status_code == 200
    assert api.get("/v1/jobs", headers=api.h(roles=())).status_code == 403
    assert api.post("/v1/jobs", json=job(), headers=api.h(tenant="nobody")).status_code == 403


def test_tenants_are_isolated_from_each_other(api):
    jid = api.post("/v1/jobs", json=job(schedule={"kind": "once", "run_at": "2099-01-01T00:00:00Z"}), headers=api.h()).json()["job_id"]
    persisted(api, jid)
    other = api.h(tenant="lowco")
    assert api.get(f"/v1/jobs/{jid}", headers=other).status_code == 404
    assert api.put(f"/v1/jobs/{jid}", json=job(), headers=other).status_code == 404
    assert api.delete(f"/v1/jobs/{jid}", headers=other).status_code == 404
    assert api.post(f"/v1/jobs/{jid}/trigger", headers=other).status_code == 404
    assert api.get(f"/v1/jobs/{jid}/runs", headers=other).status_code == 404
    assert api.get("/v1/search/jobs", params={"q": "nightly"}, headers=other).json()["total"] == 0


# ---- create / read-your-write / validation --------------------------------------------------------
def test_a_new_job_is_readable_immediately_and_then_persisted(api):
    r = api.post("/v1/jobs", json=job(tags=["etl", "daily"], priority=80, schedule={"kind": "cron", "cron": "0 2 * * *", "timezone": "America/New_York"}), headers=api.h())
    assert r.status_code == 202 and r.json()["status"] == "ACCEPTED"
    jid = r.json()["job_id"]
    first = api.get(f"/v1/jobs/{jid}", headers=api.h())
    assert first.status_code == 200 and first.json()["name"] == "nightly-report"        # served from Redis if the DB is not there yet
    persisted(api, jid)
    j = api.get(f"/v1/jobs/{jid}", headers=api.h()).json()
    assert (j["lane"], j["tier"], j["status"], j["version"], j["tags"]) == ("high", "critical", "ACTIVE", 1, ["daily", "etl"])
    assert j["schedule"]["cron"] == "0 2 * * *" and j["next_run_at"] is not None


@pytest.mark.parametrize("bad, why", [
    ({"schedule": {"kind": "cron", "cron": "nonsense"}}, "invalid cron"),
    ({"schedule": {"kind": "cron", "cron": "* * * * *", "timezone": "Mars/Base"}}, "time zone"),
    ({"schedule": {"kind": "once"}}, "run_at"),
    ({"schedule": {"kind": "once", "run_at": "2030-01-01T00:00:00"}}, "UTC offset"),
    ({"priority": 0}, "priority"), ({"priority": 102}, "priority"), ({"max_retries": 11}, "max_retries"),
    ({"spec": {"image": "x", "env": {"DB_PASSWORD": "hunter2"}}}, "looks like a secret"),
    ({"spec": {"image": "x", "env": {"1bad": "v"}}}, "environment variable"),
    ({"spec": {"image": "x", "resources": {"cpu": "lots"}}}, "cpu"),
    ({"spec": {"image": "x", "surprise": 1}}, "surprise"),
    ({"tags": ["Has Space"]}, "tag"),
    ({"on_queue_timeout": "delete"}, "on_queue_timeout"), ({"queue_timeout_s": -1}, "queue_timeout_s"), ({"max_requeues": 11}, "max_requeues"),
    ({"type": "spark", "spec": {"application": "a.jar"}}, "main_class"),
    ({"type": "spark", "spec": {"application": "a.py", "conf": {"spark.kubernetes.namespace": "kube-system"}}}, "managed by the platform"),
    ({"type": "script", "spec": {"uri": "https://evil.example/x.py"}}, "uri"),
])
def test_invalid_jobs_are_rejected_with_a_reason(api, bad, why):
    r = api.post("/v1/jobs", json={**job(), **bad}, headers=api.h())
    assert r.status_code == 422, r.text
    assert why.lower() in r.text.lower()


def test_cron_frequency_limits_apply_with_production_settings(settings, pool, cache, bus):
    from dataclasses import replace
    prod = replace(settings, allow_seconds_cron=False, min_cron_interval_s=60.0)
    with TestClient(create_app(prod, pool=pool, cache=cache, bus=bus)) as c:
        h = {"Authorization": "Bearer " + jwt.encode({"sub": "a", "tenant": "acme", "roles": ["submitter"], "aud": "jobsched",
                                                      "exp": int(time.time()) + 60}, settings.jwt_secret, algorithm="HS256")}
        post = lambda cron: c.post("/v1/jobs", json=job(schedule={"kind": "cron", "cron": cron}), headers=h)
        assert post("*/5 * * * *").status_code == 202
        assert post("* * * * *").status_code == 202                       # every minute is the floor
        r = post("* * * * * *")
        assert r.status_code == 422 and "seconds" in r.text
        assert post("@daily").status_code == 202


def test_the_queue_timeout_policy_is_stored_and_returned(api):
    far = {"kind": "once", "run_at": "2099-01-01T00:00:00Z"}
    jid = api.post("/v1/jobs", json=job(schedule=far, queue_timeout_s=900, on_queue_timeout="expire", max_requeues=2), headers=api.h()).json()["job_id"]
    persisted(api, jid)
    j = api.get(f"/v1/jobs/{jid}", headers=api.h()).json()
    assert (j["queue_timeout_s"], j["on_queue_timeout"], j["max_requeues"]) == (900, "expire", 2)
    plain = api.post("/v1/jobs", json=job(schedule=far), headers=api.h()).json()["job_id"]       # unset = the platform default
    persisted(api, plain)
    j = api.get(f"/v1/jobs/{plain}", headers=api.h()).json()
    assert (j["queue_timeout_s"], j["on_queue_timeout"], j["max_requeues"]) == (None, None, None)


def test_a_tenant_cannot_exceed_its_maximum_priority(api):
    assert api.post("/v1/jobs", json=job(priority=50), headers=api.h(tenant="lowco")).status_code == 202
    r = api.post("/v1/jobs", json=job(priority=51), headers=api.h(tenant="lowco"))
    assert r.status_code == 403 and "maximum of 50" in r.text


def test_the_idempotency_key_makes_a_retried_post_create_one_job(api, pool):
    h = {**api.h(), "Idempotency-Key": "order-7731"}
    a, b = api.post("/v1/jobs", json=job(), headers=h), api.post("/v1/jobs", json=job(), headers=h)
    assert a.json()["job_id"] == b.json()["job_id"]
    persisted(api, a.json()["job_id"])
    time.sleep(0.5)
    with pool.connection() as c:
        assert c.execute("SELECT count(*) AS n FROM jobs").fetchone()["n"] == 1
    assert api.post("/v1/jobs", json=job(), headers={**api.h(tenant="lowco"), "Idempotency-Key": "order-7731"}).json()["job_id"] != a.json()["job_id"]


# ---- edit / pause / resume / delete ---------------------------------------------------------------
def test_edit_uses_optimistic_concurrency_and_lifecycle_commands_work(api):
    far = {"kind": "once", "run_at": "2099-01-01T00:00:00Z"}
    jid = api.post("/v1/jobs", json=job("v1", schedule=far), headers=api.h()).json()["job_id"]
    persisted(api, jid)
    assert api.put(f"/v1/jobs/{jid}", json=job("stale", schedule=far), headers={**api.h(), "If-Match": "7"}).status_code == 412
    ok = api.put(f"/v1/jobs/{jid}", json=job("v2", schedule=far, priority=90), headers={**api.h(), "If-Match": "1"})
    assert ok.status_code == 202 and ok.json()["version"] == 2
    wait_for(lambda: api.get(f"/v1/jobs/{jid}", headers=api.h()).json()["name"] == "v2", 20, what="edit applied")
    assert api.get(f"/v1/jobs/{jid}", headers=api.h()).json()["lane"] == "high"
    assert api.post(f"/v1/jobs/{jid}/pause", headers=api.h()).status_code == 202
    wait_for(lambda: api.get(f"/v1/jobs/{jid}", headers=api.h()).json()["status"] == "PAUSED", 20, what="paused")
    assert api.post(f"/v1/jobs/{jid}/resume", headers=api.h()).status_code == 202
    wait_for(lambda: api.get(f"/v1/jobs/{jid}", headers=api.h()).json()["status"] == "ACTIVE", 20, what="resumed")
    assert api.delete(f"/v1/jobs/{jid}", headers=api.h()).status_code == 202
    wait_for(lambda: api.get(f"/v1/jobs/{jid}", headers=api.h()).status_code == 404, 20, what="deleted")


# ---- search ---------------------------------------------------------------------------------------
def test_search_finds_jobs_by_text_tag_priority_and_type_within_the_tenant(api):
    far = {"kind": "once", "run_at": "2099-01-01T00:00:00Z"}
    docs = [("revenue-rollup", ["finance", "daily"], 80, "Aggregates revenue per region"), ("customer-export", ["crm"], 30, "Exports customers to the warehouse"),
            ("revenue-audit", ["finance"], 50, "Audits the revenue rollup"), ("cleanup-temp", ["ops"], 10, "Deletes temporary files")]
    for name, tags, prio, desc in docs:
        r = api.post("/v1/jobs", json=job(name, tags=tags, priority=prio, description=desc, schedule=far), headers=api.h())
        persisted(api, r.json()["job_id"])
    api.post("/v1/jobs", json=job("revenue-other-tenant", schedule=far), headers=api.h(tenant="lowco"))
    s = lambda **p: api.get("/v1/search/jobs", params=p, headers=api.h()).json()
    assert {i["name"] for i in s(q="revenue")["items"]} == {"revenue-rollup", "revenue-audit"}      # text, not the other tenant's
    assert s(q="revenue")["items"][0]["name"] in ("revenue-rollup", "revenue-audit") and s(q="revenue")["items"][0]["rank"] > 0
    assert [i["name"] for i in s(q="warehouse")["items"]] == ["customer-export"]                    # description is searchable
    assert {i["name"] for i in s(tag="finance")["items"]} == {"revenue-rollup", "revenue-audit"}
    assert {i["name"] for i in s(priority_min=50)["items"]} == {"revenue-rollup", "revenue-audit"}
    assert {i["name"] for i in s(priority_max=30)["items"]} == {"customer-export", "cleanup-temp"}
    assert {i["name"] for i in s(q="rev")["items"]} == {"revenue-rollup", "revenue-audit"}          # name prefix
    assert s(type="spark")["total"] == 0 and s(q="zzz")["total"] == 0 and s(limit=2)["total"] == 4 and len(s(limit=2)["items"]) == 2
    assert api.get("/v1/search/jobs", params={"limit": 1000}, headers=api.h()).status_code == 422


# ---- rate limiting --------------------------------------------------------------------------------
def test_rate_limit_is_per_tenant_and_returns_retry_after(settings, pool, cache, bus):
    from dataclasses import replace
    with TestClient(create_app(replace(settings, rate_limit_write_per_min=60), pool=pool, cache=cache, bus=bus)) as c:
        h = lambda tenant: {"Authorization": "Bearer " + jwt.encode({"sub": "a", "tenant": tenant, "roles": ["submitter"], "aud": "jobsched",
                                                                    "exp": int(time.time()) + 60}, settings.jwt_secret, algorithm="HS256")}
        codes = [c.post("/v1/jobs", json=job(), headers=h("lowco")).status_code for _ in range(30)]
        assert codes[:10] == [202] * 10                   # burst = max(10, per_min/6)
        assert 429 in codes
        r = c.post("/v1/jobs", json=job(), headers=h("lowco"))
        assert r.status_code == 429 and int(r.headers["Retry-After"]) >= 1
        assert c.post("/v1/jobs", json=job(), headers=h("acme")).status_code == 202       # other tenants unaffected
        assert c.get("/v1/jobs", headers=h("lowco")).status_code == 200                   # reads have their own bucket


# ---- webhook --------------------------------------------------------------------------------------
def test_webhook_requires_a_valid_fresh_signature(api, settings):
    jid = api.post("/v1/jobs", json=job(schedule={"kind": "once", "run_at": "2099-01-01T00:00:00Z"}), headers=api.h()).json()["job_id"]
    persisted(api, jid)
    secret = api.get(f"/v1/jobs/{jid}/webhook", headers=api.h()).json()["secret"]
    assert api.get(f"/v1/jobs/{jid}/webhook", headers=api.h(roles=("viewer",))).status_code == 403

    def call(body=b'{"x":1}', ts=None, secret=secret, key=None):
        ts = str(ts if ts is not None else time.time())
        sig = "sha256=" + hmac.new(secret.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
        return api.post(f"/v1/hooks/{jid}", content=body, headers={"X-Jobsched-Signature": sig, "X-Jobsched-Timestamp": ts, **({"Idempotency-Key": key} if key else {})})

    assert call().status_code == 202
    assert call(secret="0" * 64).status_code == 401                       # wrong secret
    assert call(ts=time.time() - 3600).status_code == 401                 # replay of an old request
    tampered = call()                                                     # valid
    assert tampered.status_code == 202
    a, b = call(key="evt-1"), call(key="evt-1")
    assert a.json()["run_id"] == b.json()["run_id"]                       # the same event id cannot start the job twice
    assert call(key="evt-2").json()["run_id"] != a.json()["run_id"]
    assert api.post(f"/v1/hooks/{jid}", content=b"{}", headers={"X-Jobsched-Signature": "x", "X-Jobsched-Timestamp": "1"}).status_code == 401
