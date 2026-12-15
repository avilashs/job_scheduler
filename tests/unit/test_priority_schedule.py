import re
from collections import Counter
from datetime import datetime, timedelta, timezone

import pytest

from jobsched.priority import WeightedLanes, lane_for, parse_weights, tier_for, validate_priority
from jobsched.schedule import (ScheduleError, as_utc, backoff_delay, k8s_name, next_cron, parse_iso, run_id_for, validate_cron)

UTC = timezone.utc


@pytest.mark.parametrize("p, lane, tier", [(1, "low", "adhoc"), (33, "low", "adhoc"), (34, "normal", "standard"), (66, "normal", "standard"),
                                           (67, "high", "critical"), (100, "high", "critical"), (101, "urgent", "critical")])
def test_priority_maps_to_a_lane_and_a_kubernetes_tier(p, lane, tier):
    assert (lane_for(p), tier_for(p)) == (lane, tier)


@pytest.mark.parametrize("bad", [0, 102, -1, 1.5, "50", True, None])
def test_priority_must_be_an_integer_from_1_to_101(bad):
    with pytest.raises(ValueError):
        validate_priority(bad)


def test_weights_parse_and_reject_nonsense():
    assert dict(parse_weights("high:100,normal:10,low:1")) == {"high": 100, "normal": 10, "low": 1}
    assert parse_weights("high:5")["low"] == 1                     # unspecified lanes get weight 1
    for bad in ("urgent:5", "mid:3", "high:0", "high:x", "high"):
        with pytest.raises(ValueError):
            parse_weights(bad)


def test_weighted_lanes_converge_to_the_configured_ratio_and_skip_empty_lanes():
    w = WeightedLanes(parse_weights("high:100,normal:10,low:1"))
    assert Counter(w.pick({"high", "normal", "low"}) for _ in range(1110)) == {"high": 1000, "normal": 100, "low": 10}
    w = WeightedLanes(parse_weights("high:100,normal:10,low:1"))
    assert Counter(w.pick({"normal", "low"}) for _ in range(110)) == {"normal": 100, "low": 10}      # an empty lane never blocks the others
    assert w.pick(set()) is None
    picks = [WeightedLanes({"a": 3, "b": 1}).pick({"a", "b"})]
    seq = []
    w = WeightedLanes({"a": 3, "b": 1})
    seq = [w.pick({"a", "b"}) for _ in range(8)]
    assert seq.count("b") == 2 and "bb" not in "".join(seq)                                              # interleaved, not bursty


NOW = datetime(2026, 11, 15, 12, 0, tzinfo=UTC)


def test_cron_validation_enforces_syntax_seconds_and_a_minimum_interval():
    ok = lambda e, **k: validate_cron(e, "UTC", min_interval_s=60, allow_seconds=False, now=NOW, **k)
    for good in ("*/5 * * * *", "0 2 * * *", "@daily", "0 0 1 * *", "* * * * *"):
        ok(good)
    for bad, why in (("nonsense", "invalid"), ("* * * * * *", "seconds"), ("* * *", "invalid"), ("*/1 * * * * *", "seconds")):
        with pytest.raises(ScheduleError, match=why):
            ok(bad)
    with pytest.raises(ScheduleError, match="minimum interval"):
        validate_cron("* * * * * *", "UTC", min_interval_s=60, allow_seconds=True, now=NOW)
    with pytest.raises(ScheduleError, match="time zone"):
        validate_cron("* * * * *", "Mars/Base", min_interval_s=60, allow_seconds=False, now=NOW)


def test_next_cron_respects_the_time_zone_including_daylight_saving():
    assert next_cron("0 2 * * *", "America/New_York", datetime(2026, 11, 15, 12, tzinfo=UTC)) == datetime(2026, 11, 16, 7, tzinfo=UTC)   # EST, UTC-5
    assert next_cron("0 2 * * *", "America/New_York", datetime(2026, 7, 15, 12, tzinfo=UTC)) == datetime(2026, 7, 16, 6, tzinfo=UTC)      # EDT, UTC-4
    assert next_cron("0 9 * * 1", "UTC", NOW).weekday() == 0                                                                                  # a Monday


def test_timestamps_without_an_offset_are_refused():
    with pytest.raises(ScheduleError):
        as_utc(datetime(2026, 1, 1))
    assert parse_iso("2026-01-01T00:00:00Z") == datetime(2026, 1, 1, tzinfo=UTC)


def test_retry_backoff_is_exponential_capped_and_jittered():
    mid = lambda a: backoff_delay(a, 30, 900, lambda: 0.5)
    assert [mid(a) for a in (1, 2, 3, 4, 5, 6, 7)] == [30, 60, 120, 240, 480, 900, 900]
    assert backoff_delay(1, 30, 900, lambda: 0.0) == pytest.approx(24) and backoff_delay(1, 30, 900, lambda: 1.0) == pytest.approx(36)   # +/-20%


def test_run_ids_and_kubernetes_names_are_deterministic_and_valid():
    t = NOW
    a, b = run_id_for("job-1", t), run_id_for("job-1", t)
    assert a == b and a != run_id_for("job-2", t) and a != run_id_for("job-1", t + timedelta(microseconds=1))
    assert a != run_id_for("job-1", t, "manual:abc") and run_id_for("job-1", t, "manual:abc") == run_id_for("job-1", t, "manual:abc")
    n = k8s_name(a, 3)
    assert n == k8s_name(a, 3) and n != k8s_name(a, 4) and n != k8s_name(run_id_for("job-2", t), 3)
    assert re.fullmatch(r"js-[a-z2-7]{16}-a3", n) and len(n) <= 40
