"""Runtime configuration. Every field can be overridden with the environment variable JOBSCHED_<FIELD>."""
from __future__ import annotations

import dataclasses
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    # --- backing services -------------------------------------------------------------------
    database_url: str = "postgresql://jobsched@localhost:5432/jobsched"
    redis_url: str = "redis://localhost:6379/0"
    kafka_bootstrap: str = "localhost:9092"
    kafka_partitions: int = 6
    kafka_replication: int = 1
    kafka_max_poll_interval_ms: int = 300000
    topic_prefix: str = "jobsched"

    # --- watcher: DB poll + exact-timestamp release + retries -------------------------------
    poll_interval_s: float = 20.0          # DB scan period (diagram: "poll every 20s")
    lookahead_s: float = 0.0               # 0 => poll_interval * 1.5 + 1
    release_tick_s: float = 0.5            # how often the Redis sorted set is drained (timestamp precision)
    scan_limit: int = 1000
    retry_base_s: float = 30.0
    retry_max_s: float = 900.0
    defer_base_s: float = 30.0             # backoff when the tenant's quota is exhausted (no attempt consumed)
    defer_max_s: float = 300.0
    defer_give_up_s: float = 3600.0
    run_payload_ttl_s: int = 604800
    recover_grace_s: float = 60.0         # a scheduled run with no DB row after this long is re-queued (Redis loss recovery)
    cancel_ttl_s: int = 86400

    # --- queue sweeper: what happens to runs that wait too long in QUEUED -----------------------
    queue_timeout_s: float = 3600.0        # default per-run limit; a job can override it (0 = never)
    queue_timeout_action: str = "requeue"  # requeue = move back to scheduled and process | expire = remove and notify
    max_requeues: int = 3                  # after this many requeues the run expires
    requeue_delay_s: float = 30.0          # backoff base between requeues

    # --- priority lanes (Kafka has no per-message priority, so lanes are separate topics) ---
    lane_weights: str = "high:100,normal:10,low:1"   # weighted consumption; "urgent" (101) is always drained first

    # --- scheduling validation --------------------------------------------------------------
    min_cron_interval_s: float = 60.0
    allow_seconds_cron: bool = False

    # --- API gateway concerns ---------------------------------------------------------------
    jwt_secret: str = ""                   # HS256 (dev/test)
    jwt_public_key: str = ""               # RS256/ES256 PEM
    jwt_jwks_url: str = ""                 # OIDC JWKS endpoint
    jwt_algorithms: str = "HS256"
    jwt_audience: str = "jobsched"
    jwt_issuer: str = ""
    rate_limit_read_per_min: int = 1200
    rate_limit_write_per_min: int = 300
    webhook_key: str = "change-me"         # server secret; per-job webhook secrets are derived from it
    pending_ttl_s: int = 120
    api_docs: bool = False                 # serve /docs and /openapi.json (off by default)
    tenant_cache_ttl_s: float = 15.0

    # --- executor ---------------------------------------------------------------------------
    executor_id: str = ""
    max_concurrent: int = 20
    lease_namespace: str = "jobsched-system"
    lease_duration_s: int = 15
    lease_renew_s: float = 5.0
    cancel_poll_s: float = 2.0
    submit_attempts: int = 4
    script_fetch_image: str = "amazon/aws-cli:2.17.52"
    python_image: str = "python:3.12-slim"
    spark_image: str = "docker.io/library/spark:3.5.3"
    job_ttl_s: int = 3600

    metrics_port: int = 9090

    @property
    def lookahead(self) -> float:
        return self.lookahead_s or self.poll_interval_s * 1.5 + 1.0

    @classmethod
    def from_env(cls, environ=None, **overrides) -> "Settings":
        import os
        env = os.environ if environ is None else environ
        kw: dict = {}
        for f in dataclasses.fields(cls):
            raw = env.get("JOBSCHED_" + f.name.upper())
            if raw is None:
                continue
            typ = type(f.default)
            kw[f.name] = (raw.strip().lower() in ("1", "true", "yes", "on")) if typ is bool else typ(raw)
        kw.update(overrides)
        return cls(**kw)
