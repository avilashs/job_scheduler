"""Kafka wrappers: topics, an idempotent producer, and consumer construction."""
from __future__ import annotations

import json
import logging
import threading

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from .config import Settings
from .priority import LANES

log = logging.getLogger(__name__)


class Topics:
    def __init__(self, s: Settings):
        p = self.prefix = s.topic_prefix
        self.state = f"{p}.state"          # commands for the Consumer Service (every DB write travels here)
        self.retry = f"{p}.retry"          # failed attempts, read by the Watcher
        self.dead = f"{p}.dead"            # runs that exhausted their retries or can never succeed
        self.triggers = f"{p}.triggers"    # external event triggers
        self.notify = f"{p}.notify"        # operator notifications: run.requeued, run.expired, run.dead_lettered
        self._run = {lane: f"{p}.run.{lane}" for lane in LANES}

    def group(self, name: str) -> str:
        return f"{self.prefix}-{name}"

    def run(self, lane: str) -> str:
        return self._run[lane]

    def run_topics(self) -> list[str]:
        return [self._run[l] for l in LANES]

    def all(self) -> list[str]:
        return [self.state, self.retry, self.dead, self.triggers, self.notify, *self.run_topics()]


def ensure_topics(s: Settings, topics: Topics) -> None:
    admin = AdminClient({"bootstrap.servers": s.kafka_bootstrap})
    futures = admin.create_topics([NewTopic(t, num_partitions=s.kafka_partitions, replication_factor=s.kafka_replication)
                                   for t in topics.all()])
    for topic, fut in futures.items():
        try:
            fut.result()
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


class Bus:
    """Producer: acks=all and idempotent, so a retried send can never duplicate a message."""

    def __init__(self, s: Settings):
        self._p = Producer({"bootstrap.servers": s.kafka_bootstrap, "acks": "all", "enable.idempotence": True,
                            "linger.ms": 5, "client.id": "jobsched"})
        self._errors: list = []
        self._lock = threading.Lock()

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            with self._lock:
                self._errors.append(err)

    def send(self, topic: str, key: str, value: dict, *, flush: bool = True) -> None:
        self._p.produce(topic, key=key.encode(), value=json.dumps(value, default=str).encode(), on_delivery=self._on_delivery)
        if flush:
            self.flush()
        else:
            self._p.poll(0)

    def flush(self, timeout: float = 15.0) -> None:
        remaining = self._p.flush(timeout)
        with self._lock:
            errors, self._errors = self._errors, []
        if remaining or errors:
            raise RuntimeError(f"kafka delivery failed: {errors[:1] or f'{remaining} message(s) not delivered'}")


def make_consumer(s: Settings, group: str, topics: list[str], *, on_assign=None, **extra) -> Consumer:
    cfg = {"bootstrap.servers": s.kafka_bootstrap, "group.id": group, "enable.auto.commit": False,
           "auto.offset.reset": "earliest", "session.timeout.ms": 10000, "max.poll.interval.ms": 300000}
    cfg.update(extra)
    cfg["session.timeout.ms"] = min(cfg["session.timeout.ms"], cfg["max.poll.interval.ms"])    # Kafka rejects session > max.poll
    c = Consumer(cfg)
    c.subscribe(topics, **({"on_assign": on_assign} if on_assign else {}))
    return c


def decode(msg) -> dict | None:
    try:
        v = json.loads(msg.value())
        return v if isinstance(v, dict) else None
    except (ValueError, TypeError):
        return None
