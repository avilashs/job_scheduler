# API reference

Base path `/v1`. JSON in, JSON out. Interactive OpenAPI docs (`/docs`, `/openapi.json`) are off by default; set `JOBSCHED_API_DOCS=true` to serve them.

## Authentication and limits

Every call except `/healthz`, `/readyz`, `/metrics` and the signed webhook needs `Authorization: Bearer <JWT>`.

| Claim | Meaning |
|---|---|
| `tenant` | the tenant id; **every query is scoped to it** |
| `roles` | `viewer` (read), `submitter` (read + write), `admin` |
| `aud` | must equal `JOBSCHED_JWT_AUDIENCE` (default `jobsched`) |
| `exp`, `sub` | required |

| Status | Meaning |
|---|---|
| 401 | missing, expired, wrong-audience or badly signed token |
| 403 | role too low; tenant not onboarded; priority above the tenant's maximum |
| 404 | not found **or belonging to another tenant** (the two are indistinguishable) |
| 409 | the job is still being created, or the run already finished |
| 412 | `If-Match` version does not match |
| 422 | validation failed (the message says which field and why) |
| 429 | rate limit; wait `Retry-After` seconds |

Writes answer `202 Accepted`: the command is durably queued and the Consumer Service applies it within moments.
A new job can be read straight away (`"persisted": false` until it is stored).

## Jobs

```bash
TOKEN=...   # a JWT with tenant=acme, roles=[submitter]
API=https://jobsched.example.com
```

**Create** `POST /v1/jobs`

```bash
curl -X POST $API/v1/jobs -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: nightly-report-v1" \
  -H 'Content-Type: application/json' -d '{
    "name": "nightly-report",
    "description": "Revenue rollup per region",
    "tags": ["finance", "daily"],
    "type": "script",
    "spec": {"uri": "s3://acme-scripts/finance/rollup.py", "sha256": "<hex>", "args": ["--region", "all"],
             "env": {"LOG_LEVEL": "info"},
             "secret_env": [{"name": "DB_PASSWORD", "secret_name": "finance-db", "key": "password"}],
             "resources": {"cpu": "1", "memory": "2Gi"}},
    "schedule": {"kind": "cron", "cron": "15 2 * * *", "timezone": "America/New_York"},
    "priority": 80, "max_retries": 3, "timeout_s": 3600
  }'
```

| Field | Notes |
|---|---|
| `type` | `script` (Python file in S3), `container` (any image), `spark` (driver Job; executors created by Spark) |
| `spec` | depends on `type`; unknown fields are rejected. Literal env names containing PASSWORD / SECRET / TOKEN / API_KEY are refused: use `secret_env` |
| `schedule.kind` | `immediate` (default, starts now), `once` (needs `run_at`, with a UTC offset), `cron` (5 fields or `@daily`-style; the minimum interval is configurable, default 60 s). Six-field expressions are off by default; when enabled, the sixth field is **seconds, last**: `* * * * * */2` is every 2 seconds |
| `priority` | 1–101. 101 = urgent (strictly first); 67–100 high; 34–66 normal; 1–33 low. It also sets the Kubernetes PriorityClass tier |
| `max_retries` | 0–10; the total number of attempts is `max_retries + 1`. Exit code 42 is never retried |
| `queue_timeout_s` | how long a run may wait in `QUEUED` before the queue sweeper acts (default 3600; `0` = never) |
| `on_queue_timeout` | `requeue` (move it back to scheduled and process it; the default) or `expire` (remove it and notify) |
| `max_requeues` | 0–10 (default 3): requeues allowed before the run expires |
| `Idempotency-Key` | the same key always returns the same job id and creates one job |

Response: `{"job_id": "...", "status": "ACCEPTED", "version": 1, "next_run_at": "...", "run_id": "..."}` (`run_id` for `immediate`).

The other two types:

```json
{"type": "container", "spec": {"image": "registry.example.com/etl:1.4", "command": ["/app/run"], "args": ["--fast"]}}
{"type": "spark", "spec": {"application": "/opt/spark/examples/jars/spark-examples_2.12-3.5.3.jar",
                           "main_class": "org.apache.spark.examples.SparkPi", "args": ["1000"],
                           "num_executors": 4, "executor_cores": 2, "executor_memory": "4g", "driver_memory": "2g"}}
```

| Call | |
|---|---|
| `GET /v1/jobs/{id}` | one job |
| `GET /v1/jobs?status=&limit=&offset=` | list |
| `PUT /v1/jobs/{id}` | replace the definition; add `If-Match: <version>` to guard against concurrent edits |
| `POST /v1/jobs/{id}/pause` · `/resume` | stop / restart scheduling |
| `DELETE /v1/jobs/{id}` | delete (runs already in flight continue; cancel them first if needed) |
| `POST /v1/jobs/{id}/trigger` | run now. Send `Idempotency-Key` so a client retry starts one run |
| `GET /v1/jobs/{id}/webhook` | the webhook URL and signing secret (submitter role) |
| `POST /v1/jobs/{id}/cancel` | cancel every active run of the job |

## Search

`GET /v1/search/jobs?q=revenue&tag=finance&status=ACTIVE&type=script&schedule=cron&priority_min=50&priority_max=100&limit=20&offset=0`

Full-text over name, description, tags and type (plus name-prefix matching), ranked, tenant-scoped.
Returns `{"total": n, "items": [{...job..., "rank": 0.07}]}`.

## Runs

| Call | |
|---|---|
| `GET /v1/jobs/{id}/runs?state=` | runs of a job, newest first |
| `GET /v1/runs?state=&dead=true` | runs across the tenant; `dead=true` lists **dead letters** (exhausted retries or non-retryable) |
| `GET /v1/runs/{run_id}` | one run with its full state timeline |
| `POST /v1/runs/{run_id}/cancel` | cancel; a running Job is deleted within a few seconds |

States: `QUEUED` → `RUNNING` → `SUCCESS`; a failed attempt goes `RETRYING` (retry count = `attempt - 1`) → `QUEUED` again;
terminal: `SUCCESS`, `FAILED` (with `dead_lettered`), `CANCELLED`, `EXPIRED` (it waited in the queue past its limit and was never started). A run that waits for tenant quota stays `QUEUED`
without using a retry. Small results (a JSON object written to the container's termination message, up to 4 KiB)
appear in `output`.

## Triggers

**Webhook** `POST /v1/hooks/{job_id}`: no token; authenticated by a signature.

```bash
BODY='{"event":"landed"}'; TS=$(date +%s)
SIG=$(printf '%s.%s' "$TS" "$BODY" | openssl dgst -sha256 -hmac "$SECRET" -hex | sed 's/^.* //')
curl -X POST $API/v1/hooks/$JOB_ID -H "X-Jobsched-Timestamp: $TS" -H "X-Jobsched-Signature: sha256=$SIG" \
     -H "Idempotency-Key: evt-4711" -d "$BODY"
```

Requests older than 5 minutes are refused; the same `Idempotency-Key` always maps to the same run.

**Kafka event trigger**: publish `{"tenant_id": "acme", "job_id": "...", "key": "<event id>"}` to `<prefix>.triggers`. One run
per distinct key; replays collapse; a `tenant_id` that does not own the job is ignored.

## Operations

`GET /healthz` (liveness) · `GET /readyz` (PostgreSQL and Redis reachable). Every component, the API included, serves Prometheus
`/metrics` on a separate internal port (9090), never on the public API port.

## Queue timeouts and notifications

A run can wait in `QUEUED` because a priority lane is backlogged, no executor is running, or a message was lost. The Watcher's
queue sweeper acts once a run has waited longer than its job's `queue_timeout_s`:

| Action | What happens | Run afterwards |
|---|---|---|
| `requeue` (while `requeue_count < max_requeues`) | moved back to *scheduled* after an exponential backoff, then published to its lane again; the timeout restarts | still `QUEUED`, `requeue_count` +1, `reason: RequeuedAfterQueueTimeout` |
| `expire` (policy, or requeues used up) | removed: it can never start later, even if a copy is still in a lane | terminal `EXPIRED`, `error` says how long it waited |

A run that is waiting for **tenant quota** is left to its own deferral loop; the sweeper takes over only if that loop disappears.
Use `POST /v1/jobs/{id}/trigger` to run an expired job again.

Every transition is published as JSON on the Kafka topic `<prefix>.notify` (subscribe a chat, e-mail or paging bridge to it):

```json
{"type": "run.requeued",      "tenant_id": "acme", "job_id": "...", "run_id": "...", "job_name": "nightly-report", "attempt": 1, "waited_s": 3601, "queue_timeout_s": 3600, "requeues": 1, "max_requeues": 3, "retry_in_s": 30}
{"type": "run.expired",       "...": "...", "waited_s": 3601, "requeues": 3, "reason": "waited 3601s in the queue (limit 3600s, requeued 3x) and was not started"}
{"type": "run.dead_lettered", "...": "...", "reason": "BackoffLimitExceeded", "error": "...", "attempts": 4}
```
