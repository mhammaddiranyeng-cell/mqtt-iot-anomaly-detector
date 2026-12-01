import json

from iot_anomaly.alerts import AlertManager, ConsoleSink, JsonlSink, MqttAlertSink, classify
from iot_anomaly.broker import InProcessBroker
from iot_anomaly.detectors import Detection

Z = Detection("zscore", 5.5, "z=+5.5")
Z_BIG = Detection("zscore", 9.0, "z=+9.0")
IF = Detection("iforest", 0.1, "odd shape")
STUCK = Detection("stuck", 50, "flat")


def test_classify():
    assert classify([Z]) == "warning"
    assert classify([Z_BIG]) == "critical"
    assert classify([Z, IF]) == "critical"
    assert classify([STUCK]) == "critical"


def test_cooldown_suppresses_duplicates_but_not_escalation():
    am = AlertManager(cooldown_s=30)
    assert am.process(100, "pump-01", "temperature", 50, [Z]) is not None
    assert am.process(110, "pump-01", "temperature", 51, [Z]) is None
    assert am.process(115, "pump-01", "current", 9, [Z]) is not None  # other stream
    escalated = am.process(120, "pump-01", "temperature", 60, [Z_BIG])
    assert escalated is not None and escalated.severity == "critical"
    assert am.process(140, "pump-01", "temperature", 52, [Z]) is None
    assert am.process(151, "pump-01", "temperature", 52, [Z]) is not None
    assert am.suppressed == 2 and len(am.alerts) == 4


def test_empty_detections_ignored():
    assert AlertManager().process(0, "d", "m", 1.0, []) is None


def test_sinks(tmp_path):
    broker = InProcessBroker()
    received, printed = [], []
    broker.subscribe("alerts/#", lambda t, p: received.append((t, json.loads(p))))
    path = tmp_path / "out" / "alerts.jsonl"
    am = AlertManager(sinks=[MqttAlertSink(broker), JsonlSink(path), ConsoleSink(printed.append)])
    am.process(42, "conveyor-02", "vibration", 3.3, [Z, IF])
    topic, body = received[0]
    assert topic == "alerts/conveyor-02/vibration"
    assert body["severity"] == "critical" and body["detectors"] == ["iforest", "zscore"]
    assert json.loads(path.read_text().strip())["ts"] == 42
    assert "CRIT conveyor-02/vibration" in printed[0]
