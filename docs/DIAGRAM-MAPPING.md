# Job dispatch pipeline: mapping to the reference diagram

The reference diagram describes a distributed job scheduler: clients → gateway → Job Service → Consumer Service → Job DB,
a Watcher that polls the DB every 20 s and publishes due jobs to Kafka (`run` / `retry` / `dead`), a Job Consumer feeding
a Job Executor that runs scripts in Docker, Redis for cache and cancel requests, ZooKeeper heartbeats, S3 for scripts,
priority lanes and exact-timestamp scheduling.

This document answers two questions: **was it already covered**, and **how is it implemented now**. It is an *analogy*
mapping, not a copy: Docker becomes a Kubernetes Job, ZooKeeper becomes a Kubernetes Lease, and so on. Each deviation is
listed with its reason.

## 1. Was it covered before?

**No.** The repository held a Kubernetes-side design (tenant isolation, quotas, priority classes, admission policies) and
deployment configuration, plus a Spark submit tool. Of the diagram's building blocks, the design mentioned **none** of:
the search service, Redis, ZooKeeper/heartbeats, the Consumer Service as sole DB writer, Kafka `run`/`retry`/`dead` topics as
a dispatch queue, numeric priority lanes, or exact-timestamp scheduling, and **no scheduler code existed at all**.

## 2. The pipeline as implemented

```mermaid
flowchart LR
  C[Clients] -->|JWT| API["Job Service + Search<br/>(api)"]
  API -->|"command (202)"| ST[(Kafka<br/>state)]
  API -. "just-submitted copy" .-> R[(Redis)]
  ST --> CS["Consumer Service<br/>(consumer)"]
  CS -->|"only writer"| DB[(PostgreSQL<br/>jobs, job_runs)]
  CS -->|cancel requests| R
  DB -->|"poll every 20s"| W["Watcher<br/>(watcher)"]
  W -->|"due runs, scored by timestamp"| R
  R -->|"drain every 0.5s: exact time"| W
  W -->|publish| L[(Kafka priority lanes<br/>urgent · high · normal · low)]
  L -->|"100:10:1, backpressure"| JC["Job Consumer"]
  JC --> EX["Job Executor<br/>(executor)"]
  EX -->|create/watch| K8S["Kubernetes Job<br/>script · container · Spark"]
  EX -->|"failed attempt"| RT[(Kafka retry)]
  RT --> W
  W -->|"exhausted / non-retryable"| DD[(Kafka dead)]
  W -->|"retry count + backoff"| ST
  EX -->|"state events"| ST
  EX -. "Lease heartbeat" .-> K8S
  W -. "expired lease: re-queue run" .-> L
  R -. "cancel requests, polled" .-> EX
```

One image, four processes: `python -m jobsched api | consumer | watcher | executor` (plus `migrate`).

## 3. Element by element

| Diagram element | Before | Now | Where | Notes |
|---|---|---|---|---|
| **LB + API Gateway**: authentication | design only | ✅ | `auth.py` | JWT bearer tokens, verified against an OIDC JWKS endpoint, a PEM key, or (dev) a shared secret. Claims: `tenant`, `roles` (`viewer`/`submitter`/`admin`), `aud`, `exp`. |
| ... authorization | design only | ✅ | `auth.py`, `api.py` | Every query is scoped to the token's tenant (verified: another tenant gets 404 on get/edit/delete/trigger/runs, and an empty result from search). Viewers cannot write. A tenant cannot submit above its maximum priority. |
| ... rate limiting | 1 mention | ✅ | `cache.py` | Per-tenant token bucket in Redis (Lua, atomic, shared by all API replicas), separate read/write buckets, `429` + `Retry-After`. Fails open if Redis is down. |
| ... routing | n/a | ✅ Service | `deploy/control-plane-workloads/api.yaml` | A Kubernetes Service. Your ingress/load balancer goes in front; not shipped. |
| **Job Service**: submit / edit jobs | none | ✅ | `api.py` | `POST/PUT /v1/jobs`, pause, resume, delete. Writes are asynchronous (command to Kafka, `202`); `GET` answers from a short-lived Redis copy until persisted. `Idempotency-Key` makes a retried POST create one job; `If-Match` gives optimistic edits. |
| **S3 Storage** (Python scripts) | 1 mention (outputs) | ✅ | `runners.py` | Job type `script`: an init container runs `aws s3 cp`, checks an optional `sha256`, then `python` runs the script. S3 credentials come from the pod's IAM role (IRSA), never from the job definition. **Not verified here:** the download itself (no AWS in the sandbox); the generated Job passes the real cluster admission policies. |
| **Job Search Service** | none | ✅ | `api.py`, `db.py` | `GET /v1/search/jobs`: full-text over name, description, tags and type, plus filters (status, type, tag, schedule, priority range), tenant-scoped, paginated. *Analogy:* PostgreSQL full-text search instead of a separate search cluster, so there is no indexing lag; the query lives behind one function if you want Elasticsearch later. |
| **Consumer Service** | none | ✅ | `consumer.py` | Single writer to the job DB. Consumes the `state` topic in batches, one transaction each, commits offsets after. Idempotent handlers: replays, duplicates and out-of-order events are safe. Poison commands go to `dead`. |
| **Job DB** (`job_runs`, `jobs`) | DAG-oriented schema | ✅ | `schema/jobs.sql` | `jobs`, `job_runs`, plus `tenants` and an append-only `run_events` timeline. A unique run id per (job, scheduled time) makes duplicate triggers collapse. |
| **Redis** (cache) | none | ✅ (loss is recovered) | `cache.py`, `watcher.py` | Holds: the exact-timestamp schedule, run payloads, cancel requests, the submit-time copy, rate-limit buckets, the Watcher's last-poll time. |
| **Watcher Service**: poll every 20 s, publish due jobs | cron idea only | ✅ | `watcher.py` | Poll interval configurable (default 20 s). Leader-only polling through a PostgreSQL advisory lock; a standby takes over if the leader dies (verified). |
| **Kafka `run` topic** | none | ✅ as 4 lanes | `bus.py` | `jobsched.run.urgent / high / normal / low`. |
| **Kafka `retry` topic** | none | ✅ | `watcher.py` | The executor publishes failed attempts; the Watcher decides. |
| **Kafka `dead` topic** | none | ✅ | `watcher.py` | Runs that exhausted their retries, can never succeed (exit code 42, rejected by an admission policy), or are poison commands. Visible through `GET /v1/runs?dead=true`. |
| **Priority in the Kafka entry** (1–100, 101) | none | ✅ (see §4) | `priority.py` | Numeric priority 1–101 → lane → Kubernetes PriorityClass tier. |
| **Support scheduling at an exact timestamp** | none | ✅ Redis sorted set | `cache.py`, `watcher.py` | Due runs sit in a sorted set scored by their due time and are drained every 0.5 s. With the DB polled only every 2 s in the test, a job was published within 1 s of its due time and never before it. |
| ... Amazon SQS option | none | ❌ not implemented | | AWS-specific. Kafka lanes plus the Redis sorted set provide the same capabilities (priority and delayed delivery). |
| **Job Consumer Service** | none | ✅ | `executor.py` (`JobConsumer`) | Drains the lanes: urgent first, then weighted 100:10:1, and only while the executor has a free slot (backpressure). Runs in the executor's process because the slot count is in-process state; a separate deployment would need a second hop. |
| **Job Executor** | none | ✅ | `executor.py` | Renders the run, checks the tenant's quota headroom, creates the Kubernetes objects, tracks the Job with **one** label-filtered watch (not one poll per run). |
| **Docker Instance**: run python script | n/a | ✅ Kubernetes Job | `runners.py` | Job types `script`, `container` and `spark` (the driver as a Job pod, executors created by Spark; see ARCHITECTURE §4.7). All pass the cluster's admission policies. |
| **Zookeeper**: heartbeat from executor | none | ✅ Kubernetes Lease | `kube.py`, `executor.py`, `watcher.py` | Each executor renews a `coordination.k8s.io` Lease every 5 s. The Watcher lists them; runs of an executor whose lease expired are re-queued. *Better than the diagram:* the Kubernetes Job keeps running when its executor dies, so the next executor **adopts** it instead of starting a second copy (verified: one Job, run completes under the new owner). ZooKeeper itself is not used; the two calls (renew, list) are the only integration point if you need it. |
| **Cancel flow**: request cancel for a running job → Redis → executor polls the cancelled jobs in running state | none | ✅ | `api.py`, `consumer.py`, `executor.py` | `POST /v1/runs/{id}/cancel` → command → Consumer Service marks the run and publishes it to Redis → the executor polls Redis for its tracked runs every 2 s and deletes the Job. Also handled: cancel before the run starts, and while it waits for a retry. |
| **Retry & recovery**: watcher updates the retry count in the DB through the consumer; failed jobs go back to Kafka | none | ✅ | `watcher.py` | Failure → `retry` topic → Watcher emits a `RETRYING` event (counted in the DB via the Consumer Service), waits an exponential backoff with jitter in the sorted set, re-queues as the next attempt. Verified: 1 try + 2 retries, then dead letter, one Kubernetes Job per attempt. |
| **Monitoring**: heartbeat | none | ✅ | all components | Leases plus Prometheus `/metrics` on every component (and alert rules, see `deploy/observability/`). |

## 4. Interpretations to confirm

The image is a hand-drawn summary, so three items needed interpretation. Tell me if you meant something else.

1. **"1–100, 101"** is read as *priority levels 1 to 100, plus 101 as "urgent"*. Larger = more urgent. 101 is drained strictly
   first; 67–100 → `high`, 34–66 → `normal`, 1–33 → `low`.
2. **"1–100 : 10 : 1"** is read as the *consumption weights* of the three non-urgent lanes: high : normal : low = 100 : 10 : 1.
   Verified with a backlog and one executor slot: urgent first, then high, then normal, then low, with the ratio holding and
   nothing starving. Weights are configurable (`JOBSCHED_LANE_WEIGHTS`).
3. **The three options** listed for priority and timestamps (Kafka priority entries, Redis sorted set, Amazon SQS) are read
   as *alternatives*. Kafka lanes provide priority, the Redis sorted set provides exact timestamps, and SQS is not used.

Within a lane, order is FIFO: Kafka cannot sort messages by a finer priority. The fine-grained number still matters
in the cluster, because it selects the Kubernetes PriorityClass tier (critical / standard / adhoc), which is what decides
who gets capacity and who is preempted when the cluster is full.

## 5. Beyond the diagram (needed for Kubernetes and multiple tenants)

- **Tenant quota admission before submit.** Kubernetes only enforces object-count quotas when a Job is created. CPU and
  memory quotas are checked later, when the Job controller creates the pod, and a refusal there is retried silently,
  leaving a Job with no pods while its deadline runs down. The executor therefore checks the quota's headroom first and
  *defers* the run (no attempt consumed) until it fits (verified: the second job waited at attempt 1, then ran when the first
  finished).
- **Triggers beyond the diagram:** manual (`POST /v1/jobs/{id}/trigger`), signed webhooks (HMAC, 5-minute replay window)
  and Kafka event triggers, all idempotent by key.
- **Queue timeouts.** A run stuck in `QUEUED` (backlogged lane, no executor, lost message) is moved on by the Watcher's queue
  sweeper: moved back to scheduled and processed (bounded, with backoff) or expired and removed so it can never start later,
  with a notification on `<prefix>.notify` either way. Policy is per job (`queue_timeout_s`, `on_queue_timeout`, `max_requeues`).
- **Recovery after cache loss.** If Redis loses the in-flight schedule, the Watcher re-queues the missing runs from the
  database (same run ids, so nothing duplicates); see DEPLOYMENT.md step 8.
- **Saturated executors stay in their consumer groups** (partitions paused, polling continues), and each lane has its own
  consumer group, so one lane's startup never rebalances the others.
- **Ownership fencing.** When a run changes executor, only a newer report can take ownership, so a replayed report from the
  previous owner cannot take it back.
- **Guardrails unchanged.** Everything the executor creates passes the cluster's admission policies, Pod Security,
  LimitRange and quotas; the control-plane identities have no access to Secrets.

## 6. What is not implemented

- **DAG dependencies** (a task waiting for upstream tasks, passing outputs): the pipeline above runs *independent*
  jobs. The DAG engine from ARCHITECTURE §1 would sit on top, submitting a job per task. Not built.
- **Tenant Operator** (automatic onboarding): onboarding is still manual (DEPLOYMENT.md step 6).
- **Amazon SQS** and **ZooKeeper** back-ends (see above).
- **Kafka consumer-lag alerts** need a Kafka exporter, which is not shipped.
