from prometheus_client import Counter, Gauge, Histogram

JOBS_SUBMITTED = Counter("jobsched_jobs_submitted_total", "Job definitions accepted by the Job Service", ["tenant", "type"])
RUNS_PUBLISHED = Counter("jobsched_runs_published_total", "Runs published to a Kafka priority lane", ["lane"])
RUNS_STARTED = Counter("jobsched_runs_started_total", "Runs started (Kubernetes Job created or adopted)", ["lane", "type"])
RUN_RESULTS = Counter("jobsched_run_results_total", "Run attempts by outcome", ["outcome"])
RETRIES = Counter("jobsched_retries_scheduled_total", "Retries scheduled by the watcher")
DEAD_LETTERS = Counter("jobsched_dead_letters_total", "Runs sent to the dead-letter topic", ["reason"])
DEFERRALS = Counter("jobsched_quota_deferrals_total", "Submissions deferred because the tenant quota was exhausted")
ADOPTIONS = Counter("jobsched_run_adoptions_total", "Runs adopted from a dead executor")
QUEUE_REQUEUED = Counter("jobsched_queue_requeued_total", "Queued runs the sweeper moved back to scheduled")
QUEUE_EXPIRED = Counter("jobsched_queue_expired_total", "Queued runs the sweeper expired")
CANCELS = Counter("jobsched_cancels_total", "Runs cancelled", ["when"])
RATE_LIMITED = Counter("jobsched_api_rate_limited_total", "API requests rejected by the rate limiter", ["tenant"])
SCHEDULE_LAG = Histogram("jobsched_schedule_lag_seconds", "Actual publish time minus the scheduled time",
                         buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300))
WATCHER_LAST_POLL = Gauge("jobsched_watcher_last_poll_timestamp_seconds", "Unix time of the last successful DB poll")
EXECUTOR_SLOTS_USED = Gauge("jobsched_executor_slots_used", "Runs currently tracked by this executor")
CONSUMER_BATCH = Histogram("jobsched_consumer_batch_size", "Commands applied per DB transaction", buckets=(1, 5, 20, 50, 100, 200))
