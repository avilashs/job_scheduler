# jobsched: a multi-tenant, Kubernetes-native DAG scheduler

Design, reference manifests and a job dispatch service for a distributed scheduler that runs Python scripts, containers and
Apache Spark (native `batch/v1 Job` driver, or the Spark Operator) across many tenants.
Each tenant is confined by ResourceQuota, LimitRange, RBAC, NetworkPolicy, PriorityClass and
ValidatingAdmissionPolicy.

**Start here →** [docs/DIAGRAM-MAPPING.md](docs/DIAGRAM-MAPPING.md) (what the job dispatch pipeline is and how it maps to the reference diagram) ·
[docs/API.md](docs/API.md) · [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) (design) · [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) (readiness + runbook)

> **Status.** The cluster guardrails and the **job dispatch service** are built and verified for staging: submit, schedule
> (cron, one-shot at an exact timestamp, manual, webhook, Kafka event), prioritise (lanes), run (Python scripts from S3,
> containers, Spark), retry with backoff, dead-letter, cancel, and recover from a dead executor, with JWT auth,
> tenant isolation and rate limiting in front. Not built: the **DAG dependency engine** and the Tenant Operator.
> See DEPLOYMENT.md §1 for the evidence and the gaps.

## The dispatch service

```
Clients → api ─(command)→ Kafka state → consumer → PostgreSQL ← watcher ─(due runs)→ Redis sorted set ─(exact time)→
Kafka lanes urgent|high|normal|low → executor → Kubernetes Job (script | container | spark)
                                        └─ failed → Kafka retry → watcher → backoff → lane … or → Kafka dead
```

```bash
python -m jobsched <api|consumer|watcher|executor|migrate>        # one image, five commands (see Dockerfile)
```

## Layout

```
jobsched/                            The dispatch service (Python): api, consumer, watcher, executor, runners, ...
schema/jobs.sql                      Job store DDL (jobs, job_runs, run_events, tenants)
Dockerfile, requirements.txt         Image: python -m jobsched <component>
docs/DIAGRAM-MAPPING.md              Reference diagram -> implementation, element by element
docs/API.md                          Endpoints, auth, examples
docs/ARCHITECTURE.md                 Design (isolation model, DAG layer, scale, observability)
docs/DEPLOYMENT.md                   Readiness assessment, prerequisites, step-by-step runbook, rollback
deploy/apiserver/                    kube-apiserver AdmissionConfiguration (self-managed control planes only)
deploy/cluster/                      PriorityClasses, APF, ValidatingAdmissionPolicies
deploy/control-plane/                Namespace and split-privilege RBAC (incl. executor heartbeat leases)
deploy/control-plane-workloads/      Deployments for api / consumer / watcher / executor, migrate Job, NetworkPolicies, config
deploy/spark-operator/               Helm values for one Spark Operator shard
deploy/tenants/tenant-acme/          Complete per-tenant guardrail bundle (kustomize)
deploy/observability/                PrometheusRule (recording rules + alerts)
examples/                            DAG DSL, rendered SparkApplication, scheduled Spark job, SparkPi smoke test, ...
tools/jobsched-spark-submit          spark-submit-style CLI: renders a Spark driver Job/CronJob (no Spark Operator needed)
tests/unit/                          Fast tests (no infrastructure)
tests/e2e/                           End-to-end tests; harness.sh starts Kafka, Redis, PostgreSQL and a real Kubernetes API server
test/policy-tests.sh                 77 guardrail checks; dry-run only, safe on live clusters
```

## Tests

```bash
pip install -r requirements-dev.txt
pytest tests/unit                                    # seconds, no infrastructure
K8S_BIN=... KAFKA_TGZ=... tests/e2e/harness.sh start && source /tmp/jobsched-harness/env.sh && pytest tests/e2e
```

The end-to-end harness is documented at the top of `tests/e2e/harness.sh` (it needs PostgreSQL 16, Redis, Kafka, Java and the
Kubernetes server binaries; there is no kubelet, so the tests play the kubelet).

## Quick start (staging)

Follow [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md). It lists placeholders you must fill first (apiserver CIDR,
egress gateway, OIDC groups, quota sizes). The short version:

```bash
kubectl apply --server-side -f deploy/cluster/priorityclasses.yaml -f deploy/cluster/apf.yaml -f deploy/cluster/admission-policies.yaml
```

```bash
kubectl apply --server-side -f deploy/control-plane/
```

```bash
kubectl apply --server-side -k deploy/tenants/tenant-acme/
```

```bash
helm install spark-operator-0 spark-operator/spark-operator --version 2.2.1 -n spark-operator --create-namespace -f deploy/spark-operator/values-shard-0.yaml
```

```bash
test/policy-tests.sh tenant-acme
```

Then deploy the dispatch service itself (image, secrets, schema, components) with DEPLOYMENT.md step 8.
