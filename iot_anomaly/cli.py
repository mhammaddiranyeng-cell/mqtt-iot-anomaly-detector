"""Command line entry point: ``python -m iot_anomaly <command>``."""

from __future__ import annotations

import argparse
import time
from pathlib import Path

from .alerts import AlertManager, ConsoleSink, JsonlSink, MqttAlertSink
from .broker import InProcessBroker
from .evaluate import markdown_report, per_detector, score
from .pipeline import DEFAULT_TOPIC, AnomalyPipeline
from .simulator import FleetSimulator


def run_simulation(
    duration: float = 3600,
    seed: int = 42,
    cooldown: float = 30.0,
    quiet: bool = False,
    alerts_path: str | None = None,
    report_path: str | None = None,
    max_print: int = 25,
) -> tuple[AnomalyPipeline, str]:
    """Simulator -> in-process broker -> pipeline -> alerts, then score it."""
    broker = InProcessBroker()
    printed = {"n": 0}

    def limited_print(line: str) -> None:
        if printed["n"] < max_print:
            print(line)
        elif printed["n"] == max_print:
            print("  ... (more alerts in the report / JSONL file)")
        printed["n"] += 1

    sinks = [MqttAlertSink(broker)]
    if not quiet:
        sinks.append(ConsoleSink(limited_print))
    if alerts_path:
        sinks.append(JsonlSink(alerts_path))
    pipeline = AnomalyPipeline(alert_manager=AlertManager(cooldown_s=cooldown, sinks=sinks))
    pipeline.attach(broker, DEFAULT_TOPIC)
    alert_topic_hits = {"n": 0}
    broker.subscribe("alerts/#", lambda t, p: alert_topic_hits.__setitem__("n", alert_topic_hits["n"] + 1))

    sim = FleetSimulator(seed=seed)
    t0 = time.perf_counter()
    n = sim.publish_all(broker, duration)
    elapsed = time.perf_counter() - t0

    alerts = [(a.ts, a.device, a.metric) for a in pipeline.alert_manager.alerts]
    report = score(alerts, sim.events)
    detectors = per_detector(pipeline.detection_log, sim.events)
    meta = (
        f"{len(sim.fleet)} simulated ESP32 sensors x {duration:.0f} s @ 1 Hz = {n} MQTT messages, "
        f"seed {seed}, processed in {elapsed:.2f} s ({n / elapsed:,.0f} msg/s). "
        f"{alert_topic_hits['n']} alerts published to `alerts/#`, "
        f"{pipeline.alert_manager.suppressed} duplicate detections suppressed by the {cooldown:.0f} s cooldown."
    )
    md = markdown_report(report, detectors, meta)
    if report_path:
        Path(report_path).write_text(md, encoding="utf-8")
    return pipeline, md


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="iot_anomaly", description="MQTT IoT anomaly detector")
    sub = ap.add_subparsers(dest="cmd")

    s = sub.add_parser("simulate", help="offline: simulated fleet -> detectors -> scored report")
    s.add_argument("--duration", type=float, default=3600, help="simulated seconds (default 3600)")
    s.add_argument("--seed", type=int, default=42)
    s.add_argument("--cooldown", type=float, default=30.0)
    s.add_argument("--alerts", help="write alerts as JSON lines to this file")
    s.add_argument("--report", help="write the Markdown report to this file")
    s.add_argument("--quiet", action="store_true")

    l_ = sub.add_parser("listen", help="detect anomalies on a real MQTT broker")
    l_.add_argument("--host", default="localhost")
    l_.add_argument("--port", type=int, default=1883)
    l_.add_argument("--topic", default=DEFAULT_TOPIC)
    l_.add_argument("--alerts", help="also write alerts as JSON lines here")

    p = sub.add_parser("publish", help="act as a fleet of ESP32 publishers on a real broker")
    p.add_argument("--host", default="localhost")
    p.add_argument("--port", type=int, default=1883)
    p.add_argument("--duration", type=float, default=3600)
    p.add_argument("--speed", type=float, default=10.0, help="x real time")
    p.add_argument("--seed", type=int, default=42)

    args = ap.parse_args(argv)
    if args.cmd in (None, "simulate"):
        a = args if args.cmd else s.parse_args([])
        _, md = run_simulation(a.duration, a.seed, a.cooldown, a.quiet, a.alerts, a.report)
        print()
        print(md)
        return 0

    from .mqtt_bridge import PahoBroker, replay

    if args.cmd == "listen":
        broker = PahoBroker(args.host, args.port, client_id="iot-anomaly-listener")
        sinks = [ConsoleSink(), MqttAlertSink(broker)]
        if args.alerts:
            sinks.append(JsonlSink(args.alerts))
        pipeline = AnomalyPipeline(alert_manager=AlertManager(sinks=sinks))
        pipeline.attach(broker, args.topic)
        print(f"listening on {args.host}:{args.port} {args.topic} - Ctrl+C to stop")
        try:
            broker.loop_forever()
        except KeyboardInterrupt:
            print(f"\n{pipeline.stats}")
        return 0

    if args.cmd == "publish":
        broker = PahoBroker(args.host, args.port, client_id="esp32-fleet-sim")
        sent = replay(FleetSimulator(seed=args.seed), broker, args.duration, args.speed)
        print(f"published {sent} readings")
        return 0
    return 1
