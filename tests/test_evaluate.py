from iot_anomaly.evaluate import markdown_report, per_detector, score
from iot_anomaly.simulator import AnomalyEvent

EVENTS = [
    AnomalyEvent("pump-01", "temperature", "spike", 100, 101),
    AnomalyEvent("pump-01", "temperature", "drift", 500, 600),
    AnomalyEvent("conveyor-02", "current", "stuck", 300, 340),
]


def test_event_level_scoring():
    points = [
        (100, "pump-01", "temperature"),  # hits spike, latency 0
        (105, "pump-01", "temperature"),  # still within grace -> true alert
        (550, "pump-01", "temperature"),  # drift, latency 50
        (330, "pump-01", "temperature"),  # wrong time -> false alarm
        (320, "pump-01", "current"),      # right time, wrong stream -> false alarm
    ]
    r = score(points, EVENTS, grace=10)
    o = r.overall
    assert (o.events, o.detected, o.alerts, o.true_alerts) == (3, 2, 5, 3)
    assert o.false_alarms == 2
    assert abs(o.recall - 2 / 3) < 1e-9 and abs(o.precision - 0.6) < 1e-9
    assert o.mean_latency == 25
    assert r.by_kind["stuck"].detected == 0 and r.by_kind["drift"].latencies == [50]


def test_empty_inputs():
    r = score([], [])
    assert r.overall.recall == 0 and r.overall.precision == 0 and r.overall.f1 == 0
    assert r.overall.mean_latency is None


def test_per_detector_and_markdown():
    log = [(100, "pump-01", "temperature", "zscore"), (310, "conveyor-02", "current", "stuck")]
    dets = per_detector(log, EVENTS)
    assert dets["stuck"].detected == 1 and dets["zscore"].detected == 1
    md = markdown_report(score([p[:3] for p in log], EVENTS), dets, meta="test run")
    assert "| Recall (event) | 0.67 |" in md
    assert "| stuck | 1 | 1 | 1.00 |" in md and "test run" in md
