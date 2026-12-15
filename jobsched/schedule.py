"""Schedule maths: cron, exact timestamps, retry backoff, deterministic run ids and object names."""
from __future__ import annotations

import base64
import hashlib
import random
import uuid
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import croniter

UTC = timezone.utc
RUN_NAMESPACE = uuid.UUID("6f3c1a52-8d0e-4c4b-9a55-0c2b7d1e4f10")


class ScheduleError(ValueError):
    pass


def utcnow() -> datetime:
    return datetime.now(UTC)


def as_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        raise ScheduleError("timestamps must include a UTC offset (e.g. 2026-11-15T02:00:00Z)")
    return dt.astimezone(UTC)


def tzinfo(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError) as e:
        raise ScheduleError(f"unknown time zone {name!r}") from e


def validate_cron(expr: str, tz: str, *, min_interval_s: float, allow_seconds: bool, now: datetime | None = None) -> None:
    fields = expr.split()
    if len(fields) == 6 and not allow_seconds:
        raise ScheduleError("six-field (seconds) cron expressions are not enabled")
    if len(fields) not in (1, 5, 6) or not croniter.is_valid(expr):
        raise ScheduleError(f"invalid cron expression {expr!r}")
    zone = tzinfo(tz)
    it = croniter(expr, (now or utcnow()).astimezone(zone))
    times = [it.get_next(datetime) for _ in range(4)]
    gap = min((b - a).total_seconds() for a, b in zip(times, times[1:]))
    if gap < min_interval_s:
        raise ScheduleError(f"cron fires every {gap:g}s; the minimum interval is {min_interval_s:g}s")


def next_cron(expr: str, tz: str, after: datetime) -> datetime:
    it = croniter(expr, after.astimezone(tzinfo(tz)))
    return it.get_next(datetime).astimezone(UTC)


def backoff_delay(attempt: int, base: float, cap: float, rnd=random.random) -> float:
    """Delay before the attempt that follows failed attempt number `attempt` (1-based): exponential, +/-20% jitter."""
    return min(cap, base * (2 ** max(0, attempt - 1))) * (0.8 + 0.4 * rnd())


def run_id_for(job_id: str, scheduled_for: datetime, discriminator: str = "") -> str:
    """One run per (job, scheduled time). The same inputs always give the same id, so duplicate triggers collapse."""
    stamp = as_utc(scheduled_for).isoformat(timespec="microseconds")
    return str(uuid.uuid5(RUN_NAMESPACE, f"{job_id}|{stamp}|{discriminator}"))


def k8s_name(run_id: str, attempt: int) -> str:
    """Deterministic Kubernetes object name: a second create for the same attempt answers 409 AlreadyExists."""
    digest = hashlib.sha256(run_id.encode()).digest()
    return "js-" + base64.b32encode(digest)[:16].decode().lower() + f"-a{attempt}"


def iso(dt: datetime) -> str:
    return as_utc(dt).isoformat(timespec="microseconds")


def parse_iso(s: str) -> datetime:
    return as_utc(datetime.fromisoformat(s.replace("Z", "+00:00")))
