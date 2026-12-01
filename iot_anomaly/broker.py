"""A tiny in-process MQTT-style broker.

It implements the parts of MQTT that matter for routing sensor data:
topic levels separated by ``/`` and the ``+`` (single level) and ``#``
(multi level, last position only) wildcards. It lets the whole pipeline run
and be tested without a network broker; :mod:`iot_anomaly.mqtt_bridge`
swaps it for a real one (Mosquitto, EMQX, HiveMQ) via paho-mqtt.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import Callable

Callback = Callable[[str, bytes], None]


def validate_filter(pattern: str) -> None:
    """Raise ``ValueError`` if ``pattern`` is not a valid MQTT topic filter."""
    if not pattern:
        raise ValueError("topic filter must not be empty")
    levels = pattern.split("/")
    for i, level in enumerate(levels):
        if "#" in level and (level != "#" or i != len(levels) - 1):
            raise ValueError(f"'#' must be a whole, final level: {pattern!r}")
        if "+" in level and level != "+":
            raise ValueError(f"'+' must occupy a whole level: {pattern!r}")


def topic_matches(pattern: str, topic: str) -> bool:
    """Return True if ``topic`` matches the MQTT topic filter ``pattern``.

    >>> topic_matches("factory/+/temperature", "factory/pump-01/temperature")
    True
    >>> topic_matches("factory/#", "factory")
    True
    >>> topic_matches("factory/+", "factory/a/b")
    False
    """
    p_levels = pattern.split("/")
    t_levels = topic.split("/")
    for i, p in enumerate(p_levels):
        if p == "#":
            return True
        if i >= len(t_levels):
            return False
        if p != "+" and p != t_levels[i]:
            return False
    return len(p_levels) == len(t_levels)


@dataclass(frozen=True)
class Subscription:
    pattern: str
    callback: Callback


class InProcessBroker:
    """Synchronous publish/subscribe broker with MQTT wildcard semantics."""

    def __init__(self) -> None:
        self._subs: list[Subscription] = []
        self.published: int = 0
        self.delivered: int = 0
        self.per_topic: dict[str, int] = defaultdict(int)

    def subscribe(self, pattern: str, callback: Callback) -> Subscription:
        validate_filter(pattern)
        sub = Subscription(pattern, callback)
        self._subs.append(sub)
        return sub

    def unsubscribe(self, sub: Subscription) -> None:
        self._subs.remove(sub)

    def publish(self, topic: str, payload: bytes | str) -> int:
        """Deliver ``payload`` to every matching subscriber; return the count."""
        if "+" in topic or "#" in topic:
            raise ValueError("wildcards are not allowed in a publish topic")
        data = payload.encode() if isinstance(payload, str) else payload
        self.published += 1
        self.per_topic[topic] += 1
        n = 0
        for sub in list(self._subs):
            if topic_matches(sub.pattern, topic):
                sub.callback(topic, data)
                n += 1
        self.delivered += n
        return n
