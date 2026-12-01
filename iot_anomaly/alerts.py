"""Alert de-duplication, severity and delivery sinks."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Callable

from .detectors import Detection

SEVERITY_RANK = {"warning": 1, "critical": 2}


@dataclass
class Alert:
    ts: float
    device: str
    metric: str
    value: float
    severity: str
    detectors: list[str]
    score: float
    message: str

    def to_json(self) -> str:
        return json.dumps(asdict(self))


Sink = Callable[[Alert], None]


def classify(detections: list[Detection], critical_z: float = 8.0) -> str:
    """Critical when detectors agree or a z-score is extreme, else warning."""
    if len({d.detector for d in detections}) >= 2:
        return "critical"
    if any(d.detector == "zscore" and d.score >= critical_z for d in detections):
        return "critical"
    if any(d.detector == "stuck" for d in detections):
        return "critical"  # a dead sensor blinds every downstream interlock
    return "warning"


@dataclass
class AlertManager:
    """Turns raw detections into alerts with a per-stream cooldown.

    Within ``cooldown_s`` of the last alert on a stream, new detections are
    suppressed unless they escalate severity - one fault, one page.
    """

    cooldown_s: float = 30.0
    sinks: list[Sink] = field(default_factory=list)
    alerts: list[Alert] = field(default_factory=list)
    suppressed: int = 0
    _last: dict[tuple[str, str], tuple[float, str]] = field(default_factory=dict)

    def process(self, ts: float, device: str, metric: str, value: float, detections: list[Detection]) -> Alert | None:
        if not detections:
            return None
        severity = classify(detections)
        key = (device, metric)
        last = self._last.get(key)
        if last is not None:
            last_ts, last_sev = last
            in_cooldown = ts - last_ts < self.cooldown_s
            escalates = SEVERITY_RANK[severity] > SEVERITY_RANK[last_sev]
            if in_cooldown and not escalates:
                self.suppressed += 1
                return None
        top = max(detections, key=lambda d: d.score)
        alert = Alert(
            ts=ts,
            device=device,
            metric=metric,
            value=value,
            severity=severity,
            detectors=sorted({d.detector for d in detections}),
            score=round(top.score, 3),
            message=f"{device}/{metric}: " + "; ".join(f"[{d.detector}] {d.reason}" for d in detections),
        )
        self._last[key] = (ts, severity)
        self.alerts.append(alert)
        for sink in self.sinks:
            sink(alert)
        return alert


class ConsoleSink:
    ICON = {"warning": "WARN", "critical": "CRIT"}

    def __init__(self, printer: Callable[[str], None] = print):
        self.printer = printer

    def __call__(self, alert: Alert) -> None:
        self.printer(f"t={alert.ts:7.0f}s {self.ICON[alert.severity]} {alert.message}")


class JsonlSink:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text("")

    def __call__(self, alert: Alert) -> None:
        with self.path.open("a", encoding="utf-8") as f:
            f.write(alert.to_json() + "\n")


class MqttAlertSink:
    """Publishes alerts back onto the bus at ``alerts/<device>/<metric>``,
    where a SCADA/HMI, Node-RED flow or a PLC gateway can subscribe."""

    def __init__(self, broker, prefix: str = "alerts"):
        self.broker = broker
        self.prefix = prefix

    def __call__(self, alert: Alert) -> None:
        self.broker.publish(f"{self.prefix}/{alert.device}/{alert.metric}", alert.to_json())
