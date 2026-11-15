"""Redis: the exact-timestamp schedule (sorted set), run payloads, cancel requests, rate limiter, poll marker.

Keys (all prefixed jobsched:):
  schedule              ZSET  member "<run_id>:<attempt>:<deferrals>.<requeues>", score = unix time the run becomes due
  run:<id>:<attempt>    STR   the run message (JSON); lets the Watcher release, retry and adopt without the DB
  guard:<id>:<att>:<n>  STR   "already scheduled" marker; makes scheduling idempotent across watcher replicas
  cancel                ZSET  run ids with a pending cancel request, score = request time (trimmed by age)
  pending:job:<id>      STR   a just-submitted job, so GET works before the Consumer Service has persisted it
  rl:<tenant>:<class>   HASH  token bucket
  watcher:last_poll     STR   unix time of the last DB poll
"""
from __future__ import annotations

import json
import time

import redis

from .config import Settings

SCHEDULE_LUA = """
if not redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[3]) then return 0 end
redis.call('SET', KEYS[2], ARGV[1], 'EX', ARGV[3])
redis.call('ZADD', KEYS[3], ARGV[2], ARGV[4])
return 1
"""

TOKEN_BUCKET_LUA = """
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local rate = tonumber(ARGV[1])
local cap = tonumber(ARGV[2])
local h = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(h[1])
local ts = tonumber(h[2])
if tokens == nil then tokens = cap; ts = now end
tokens = math.min(cap, tokens + (now - ts) / 1000 * rate)
local allowed = 0
local retry = 0
if tokens >= 1 then tokens = tokens - 1; allowed = 1 else retry = (1 - tokens) / rate end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('PEXPIRE', KEYS[1], math.ceil(cap / rate * 2000) + 1000)
return {allowed, tostring(retry), tostring(tokens)}
"""


class Cache:
    P = "jobsched:"

    def __init__(self, s: Settings, client: redis.Redis | None = None):
        self.s = s
        self.r = client or redis.Redis.from_url(s.redis_url, decode_responses=True)
        self._schedule = self.r.register_script(SCHEDULE_LUA)
        self._bucket = self.r.register_script(TOKEN_BUCKET_LUA)

    # -- schedule (exact-timestamp queue) ---------------------------------------------------
    def run_key(self, run_id: str, attempt: int) -> str:
        return f"{self.P}run:{run_id}:{attempt}"

    def schedule_run(self, run: dict, due_ts: float) -> bool:
        """Queue a run for release at due_ts. False if this (run, attempt, deferral round) was already scheduled."""
        rid, att, epoch = run["run_id"], run["attempt"], f'{run.get("deferrals", 0)}.{run.get("requeues", 0)}'
        return bool(self._schedule(
            keys=[f"{self.P}guard:{rid}:{att}:{epoch}", self.run_key(rid, att), f"{self.P}schedule"],
            args=[json.dumps(run, default=str), due_ts, self.s.run_payload_ttl_s, f"{rid}:{att}:{epoch}"]))

    def due(self, now_ts: float, limit: int = 500) -> list[tuple[str, float]]:
        return self.r.zrangebyscore(f"{self.P}schedule", "-inf", now_ts, start=0, num=limit, withscores=True)

    def get_run(self, member: str) -> dict | None:
        rid, att, _epoch = member.split(":")
        raw = self.r.get(self.run_key(rid, int(att)))
        return json.loads(raw) if raw else None

    def get_run_by(self, run_id: str, attempt: int) -> dict | None:
        raw = self.r.get(self.run_key(run_id, attempt))
        return json.loads(raw) if raw else None

    def unschedule(self, members: list[str]) -> None:
        if members:
            self.r.zrem(f"{self.P}schedule", *members)

    def schedule_size(self) -> int:
        return self.r.zcard(f"{self.P}schedule")

    def mark_deferring(self, run_id: str, attempt: int, ttl_s: int) -> None:
        """A run waiting for tenant quota is alive in a deferral loop; the queue sweeper must leave it to that loop."""
        self.r.set(f"{self.P}deferring:{run_id}:{attempt}", "1", ex=ttl_s)

    def is_deferring(self, run_id: str, attempt: int) -> bool:
        return bool(self.r.exists(f"{self.P}deferring:{run_id}:{attempt}"))

    def once(self, name: str, ttl_s: int) -> bool:
        """True for the first caller within ttl_s (SET NX): a cheap cross-replica 'do this at most once'."""
        return bool(self.r.set(f"{self.P}once:{name}", "1", nx=True, ex=ttl_s))

    # -- cancel requests --------------------------------------------------------------------
    def cancel_add(self, run_id: str) -> None:
        self.r.zadd(f"{self.P}cancel", {run_id: time.time()})

    def cancelled(self, run_ids: list[str]) -> list[bool]:
        if not run_ids:
            return []
        return [s is not None for s in self.r.zmscore(f"{self.P}cancel", run_ids)]

    def cancel_trim(self) -> None:
        self.r.zremrangebyscore(f"{self.P}cancel", "-inf", time.time() - self.s.cancel_ttl_s)

    # -- just-submitted jobs ----------------------------------------------------------------
    def pending_put(self, job_id: str, doc: dict) -> None:
        self.r.set(f"{self.P}pending:job:{job_id}", json.dumps(doc, default=str), ex=self.s.pending_ttl_s)

    def pending_del(self, job_id: str) -> None:
        self.r.delete(f"{self.P}pending:job:{job_id}")

    def pending_get(self, job_id: str) -> dict | None:
        raw = self.r.get(f"{self.P}pending:job:{job_id}")
        return json.loads(raw) if raw else None

    # -- rate limiting ----------------------------------------------------------------------
    def rate_limit(self, tenant: str, klass: str, per_min: int) -> tuple[bool, float, float]:
        """Token bucket: refills per_min/60 per second, burst = max(10, per_min/6). -> (allowed, retry_after_s, remaining)"""
        cap = max(10, per_min // 6)
        allowed, retry, tokens = self._bucket(keys=[f"{self.P}rl:{tenant}:{klass}"], args=[per_min / 60.0, cap])
        return bool(int(allowed)), float(retry), float(tokens)

    # -- watcher liveness -------------------------------------------------------------------
    def mark_poll(self) -> None:
        self.r.set(f"{self.P}watcher:last_poll", time.time())

    def last_poll(self) -> float | None:
        v = self.r.get(f"{self.P}watcher:last_poll")
        return float(v) if v else None

    def ping(self) -> bool:
        return bool(self.r.ping())
