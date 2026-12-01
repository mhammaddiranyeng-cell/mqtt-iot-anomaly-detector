"""Event-level scoring of alerts against injected ground truth.

Time-series faults are events, not points, so we score them that way:

* an **event is detected** if at least one alert on the same stream falls in
  ``[start, end + grace]``; latency is the first such alert minus ``start``;
* an **alert is a true positive** if it falls in any event window on its
  stream, otherwise it is a false alarm.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Iterable

from .simulator import ANOMALY_KINDS, AnomalyEvent

Point = tuple[float, str, str]  # (ts, device, metric)


@dataclass
class Score:
    events: int = 0
    detected: int = 0
    alerts: int = 0
    true_alerts: int = 0
    latencies: list[float] = field(default_factory=list)

    @property
    def recall(self) -> float:
        return self.detected / self.events if self.events else 0.0

    @property
    def precision(self) -> float:
        return self.true_alerts / self.alerts if self.alerts else 0.0

    @property
    def f1(self) -> float:
        p, r = self.precision, self.recall
        return 2 * p * r / (p + r) if p + r else 0.0

    @property
    def false_alarms(self) -> int:
        return self.alerts - self.true_alerts

    @property
    def mean_latency(self) -> float | None:
        return sum(self.latencies) / len(self.latencies) if self.latencies else None


@dataclass
class Report:
    overall: Score
    by_kind: dict[str, Score]


def score(points: Iterable[Point], events: list[AnomalyEvent], grace: float = 10.0) -> Report:
    by_stream: dict[tuple[str, str], list[AnomalyEvent]] = defaultdict(list)
    for e in events:
        by_stream[(e.device, e.metric)].append(e)

    overall = Score(events=len(events))
    by_kind = {k: Score(events=sum(e.kind == k for e in events)) for k in ANOMALY_KINDS}
    first_hit: dict[AnomalyEvent, float] = {}

    for ts, device, metric in sorted(points):
        overall.alerts += 1
        match = next((e for e in by_stream.get((device, metric), []) if e.contains(ts, grace)), None)
        if match is None:
            continue
        overall.true_alerts += 1
        by_kind[match.kind].alerts += 1
        by_kind[match.kind].true_alerts += 1
        first_hit.setdefault(match, ts)

    for e, ts in first_hit.items():
        for s in (overall, by_kind[e.kind]):
            s.detected += 1
            s.latencies.append(ts - e.start)
    return Report(overall, by_kind)


def per_detector(detection_log: list[tuple[float, str, str, str]], events, grace: float = 10.0) -> dict[str, Score]:
    """Score each detector alone, as if it were the only one deployed."""
    names = sorted({d for *_, d in detection_log})
    out = {}
    for name in names:
        pts = [(ts, dev, met) for ts, dev, met, d in detection_log if d == name]
        out[name] = score(pts, events, grace).overall
    return out


def _fmt_latency(s: Score) -> str:
    return "-" if s.mean_latency is None else f"{s.mean_latency:.1f}"


def markdown_report(report: Report, detectors: dict[str, Score] | None = None, meta: str = "") -> str:
    lines = ["# Anomaly detection report", ""]
    if meta:
        lines += [meta, ""]
    o = report.overall
    lines += [
        "## Alerts vs injected faults",
        "",
        "| Metric | Value |",
        "|---|---|",
        f"| Fault events | {o.events} |",
        f"| Detected | {o.detected} |",
        f"| Recall (event) | {o.recall:.2f} |",
        f"| Alerts raised | {o.alerts} |",
        f"| False alarms | {o.false_alarms} |",
        f"| Precision (alert) | {o.precision:.2f} |",
        f"| F1 | {o.f1:.2f} |",
        f"| Mean detection latency (s) | {_fmt_latency(o)} |",
        "",
        "## By fault type",
        "",
        "| Fault | Events | Detected | Recall | Mean latency (s) |",
        "|---|---|---|---|---|",
    ]
    for kind, s in report.by_kind.items():
        if s.events:
            lines.append(f"| {kind} | {s.events} | {s.detected} | {s.recall:.2f} | {_fmt_latency(s)} |")
    if detectors:
        lines += [
            "",
            "## Each detector on its own (raw detections, no cooldown)",
            "",
            "| Detector | Recall | Precision | Detections |",
            "|---|---|---|---|",
        ]
        for name, s in detectors.items():
            lines.append(f"| {name} | {s.recall:.2f} | {s.precision:.2f} | {s.alerts} |")
    return "\n".join(lines) + "\n"
