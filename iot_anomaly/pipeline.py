"""MQTT message -> per-stream detectors -> alert manager."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from typing import Callable

from .alerts import Alert, AlertManager
from .detectors import StreamMonitor, default_monitor

DEFAULT_TOPIC = "factory/+/+"


@dataclass
class PipelineStats:
    messages: int = 0
    malformed: int = 0
    detections: int = 0


@dataclass
class AnomalyPipeline:
    """Consumes ``factory/<device>/<metric>`` JSON telemetry.

    Payload: ``{"ts": <seconds>, "value": <number>, "unit": "C"}``. ``ts`` is
    optional (arrival order is used if missing). Malformed messages are
    counted and dropped - a bad publisher must never crash the detector.
    """

    alert_manager: AlertManager = field(default_factory=AlertManager)
    monitor_factory: Callable[[], StreamMonitor] = default_monitor
    stats: PipelineStats = field(default_factory=PipelineStats)
    monitors: dict[tuple[str, str], StreamMonitor] = field(default_factory=dict)
    #: every raw detection, kept for per-detector evaluation
    detection_log: list[tuple[float, str, str, str]] = field(default_factory=list)

    def attach(self, broker, topic: str = DEFAULT_TOPIC) -> None:
        broker.subscribe(topic, self.on_message)

    def on_message(self, topic: str, payload: bytes) -> Alert | None:
        self.stats.messages += 1
        parts = topic.split("/")
        try:
            if len(parts) != 3:
                raise ValueError("expected factory/<device>/<metric>")
            _, device, metric = parts
            data = json.loads(payload)
            value = float(data["value"])
            if not math.isfinite(value):
                raise ValueError("non-finite value")
            ts = float(data.get("ts", self.stats.messages))
        except (ValueError, KeyError, TypeError):
            self.stats.malformed += 1
            return None
        key = (device, metric)
        monitor = self.monitors.get(key)
        if monitor is None:
            monitor = self.monitors[key] = self.monitor_factory()
        hits = monitor.update(ts, value)
        if not hits:
            return None
        self.stats.detections += len(hits)
        self.detection_log.extend((ts, device, metric, h.detector) for h in hits)
        return self.alert_manager.process(ts, device, metric, value, hits)
