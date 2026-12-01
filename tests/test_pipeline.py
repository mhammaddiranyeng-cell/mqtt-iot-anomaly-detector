import json

from iot_anomaly.alerts import AlertManager
from iot_anomaly.broker import InProcessBroker
from iot_anomaly.cli import main, run_simulation
from iot_anomaly.pipeline import AnomalyPipeline


def test_malformed_messages_are_counted_not_fatal():
    broker = InProcessBroker()
    p = AnomalyPipeline()
    p.attach(broker)
    broker.publish("factory/pump-01/temperature", "not json")
    broker.publish("factory/pump-01/temperature", json.dumps({"ts": 1}))
    broker.publish("factory/pump-01/temperature", json.dumps({"ts": 1, "value": "NaN"}))
    broker.publish("factory/pump-01/temperature", json.dumps({"ts": 1, "value": None}))
    broker.publish("factory/pump-01/temperature", json.dumps({"ts": 2, "value": 45.1}))
    assert p.stats.messages == 5 and p.stats.malformed == 4
    assert list(p.monitors) == [("pump-01", "temperature")]


def test_one_monitor_per_stream_and_alert_on_spike():
    broker = InProcessBroker()
    p = AnomalyPipeline(alert_manager=AlertManager())
    p.attach(broker)
    for t in range(200):
        for metric, base in (("temperature", 45.0), ("current", 8.5)):
            v = base + (0.1 if t % 2 else -0.1)
            broker.publish(f"factory/pump-01/{metric}", json.dumps({"ts": t, "value": v}))
    broker.publish("factory/pump-01/current", json.dumps({"ts": 200, "value": 20.0}))
    assert len(p.monitors) == 2
    alerts = p.alert_manager.alerts
    assert alerts and alerts[-1].metric == "current" and alerts[-1].severity == "critical"


def test_end_to_end_quality_on_simulated_fleet():
    pipeline, md = run_simulation(duration=2400, seed=7, quiet=True)
    assert pipeline.stats.malformed == 0
    # Score parsed back out of the report keeps this test honest about what users see.
    rows = dict(line.strip("|").split("|")[:2] for line in md.splitlines() if line.startswith("| ") and line.count("|") == 3)
    rows = {k.strip(): v.strip() for k, v in rows.items()}
    assert float(rows["Recall (event)"]) >= 0.85
    assert float(rows["Precision (alert)"]) >= 0.75


def test_cli_writes_report_and_alerts(tmp_path, capsys):
    report, alerts = tmp_path / "report.md", tmp_path / "alerts.jsonl"
    assert main(["simulate", "--duration", "1200", "--quiet", "--report", str(report), "--alerts", str(alerts)]) == 0
    assert report.read_text().startswith("# Anomaly detection report")
    lines = alerts.read_text().splitlines()
    assert lines and {"ts", "device", "metric", "severity"} <= set(json.loads(lines[0]))
    assert "Recall (event)" in capsys.readouterr().out
