"""Priority model.

Jobs carry a priority 1..101. Kafka cannot order messages by priority inside a topic, so priority is mapped to
*lanes*, each its own topic, and the executor's consumer drains them with weights (default 100:10:1):

    101        -> urgent   strictly drained first
    67..100    -> high     weight 100
    34..66     -> normal   weight 10
    1..33      -> low      weight 1   (weighted, not strict: low never starves completely)

The same number also selects the Kubernetes PriorityClass tier, which is what actually decides who gets
capacity and who is preempted when the cluster is full:

    urgent/high -> critical, normal -> standard, low -> adhoc   (jobsched-<tier>-driver / -executor)
"""
from __future__ import annotations

from collections import OrderedDict

LANES = ("urgent", "high", "normal", "low")
URGENT_PRIORITY = 101
MIN_PRIORITY, MAX_PRIORITY = 1, 101
TIER_RANK = {"adhoc": 0, "standard": 1, "critical": 2}


def validate_priority(p: int) -> int:
    if not isinstance(p, int) or isinstance(p, bool) or not MIN_PRIORITY <= p <= MAX_PRIORITY:
        raise ValueError(f"priority must be an integer between {MIN_PRIORITY} and {MAX_PRIORITY}")
    return p


def lane_for(priority: int) -> str:
    validate_priority(priority)
    if priority >= URGENT_PRIORITY:
        return "urgent"
    if priority >= 67:
        return "high"
    if priority >= 34:
        return "normal"
    return "low"


def tier_for(priority: int) -> str:
    return {"urgent": "critical", "high": "critical", "normal": "standard", "low": "adhoc"}[lane_for(priority)]


def parse_weights(spec: str) -> "OrderedDict[str, int]":
    out: "OrderedDict[str, int]" = OrderedDict()
    for part in spec.split(","):
        lane, _, w = part.strip().partition(":")
        if lane not in LANES or lane == "urgent":
            raise ValueError(f"lane weights: unknown or non-weighted lane {lane!r}")
        if not w.isdigit() or int(w) < 1:
            raise ValueError(f"lane weights: {lane!r} needs a positive integer weight")
        out[lane] = int(w)
    for lane in ("high", "normal", "low"):
        out.setdefault(lane, 1)
    return out


class WeightedLanes:
    """Smooth weighted round-robin (the nginx algorithm) over the lanes that currently have work.

    Over any window the share each lane receives converges to weight/sum(weights), with the picks interleaved
    instead of bursty, and an empty lane never blocks the others.
    """

    def __init__(self, weights: "dict[str, int]"):
        self.weights = dict(weights)
        self.current = {lane: 0 for lane in weights}

    def pick(self, available) -> "str | None":
        lanes = [l for l in self.weights if l in available]
        if not lanes:
            return None
        total = sum(self.weights[l] for l in lanes)
        for l in lanes:
            self.current[l] += self.weights[l]
        best = max(lanes, key=lambda l: self.current[l])
        self.current[best] -= total
        return best
