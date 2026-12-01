import json

import numpy as np
import pytest

from iot_anomaly.broker import InProcessBroker
from iot_anomaly.simulator import DEFAULT_FLEET, FleetSimulator


def test_deterministic_for_same_seed():
    a = FleetSimulator(seed=3).generate(900)
    b = FleetSimulator(seed=3).generate(900)
    c = FleetSimulator(seed=4).generate(900)
    assert [r.value for r in a] == [r.value for r in b]
    assert [r.value for r in a] != [r.value for r in c]


def test_readings_interleaved_and_complete():
    readings = FleetSimulator().generate(600)
    assert len(readings) == 600 * len(DEFAULT_FLEET)
    ts = [r.ts for r in readings]
    assert ts == sorted(ts)
    payload = json.loads(readings[0].to_payload())
    assert set(payload) == {"ts", "value", "unit"}


def test_events_after_warmup_and_not_overlapping():
    sim = FleetSimulator(seed=11, events_per_sensor=5)
    sim.generate(3600)
    assert sim.events
    by_stream = {}
    for e in sim.events:
        assert e.start >= sim.warmup_s and e.end < 3600 and e.end >= e.start
        by_stream.setdefault((e.device, e.metric), []).append(e)
    for evs in by_stream.values():
        evs.sort(key=lambda e: e.start)
        for a, b in zip(evs, evs[1:]):
            assert b.start > a.end + 30


def _stream(readings, device, metric):
    return {r.ts: r.value for r in readings if r.device == device and r.metric == metric}


def test_stuck_fault_freezes_value():
    sim = FleetSimulator(seed=1, kinds=("stuck",))
    readings = sim.generate(1800)
    e = sim.events[0]
    vals = _stream(readings, e.device, e.metric)
    frozen = [vals[t] for t in np.arange(e.start, e.end + 1)]
    assert len(set(frozen)) == 1


def test_spike_fault_is_large():
    sim = FleetSimulator(seed=2, kinds=("spike",))
    readings = sim.generate(1800)
    e = sim.events[0]
    spec = next(s for s in DEFAULT_FLEET if (s.device, s.metric) == (e.device, e.metric))
    vals = _stream(readings, e.device, e.metric)
    before = np.array([vals[t] for t in np.arange(e.start - 30, e.start)])
    assert abs(vals[e.start] - before.mean()) > 5 * spec.noise


def test_no_events_when_disabled_or_too_short():
    sim = FleetSimulator(events_per_sensor=0)
    sim.generate(1800)
    assert sim.events == []
    sim = FleetSimulator()
    sim.generate(400)
    assert sim.events == []


def test_unknown_kind_rejected():
    with pytest.raises(ValueError):
        FleetSimulator(kinds=("meteor",))


def test_publish_all_uses_sensor_topics():
    broker = InProcessBroker()
    n = FleetSimulator().publish_all(broker, 60)
    assert n == 60 * len(DEFAULT_FLEET)
    assert broker.per_topic["factory/pump-01/temperature"] == 60
