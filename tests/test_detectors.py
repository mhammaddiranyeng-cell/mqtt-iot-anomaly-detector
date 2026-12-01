import math

import numpy as np
from sklearn.ensemble import IsolationForest

from iot_anomaly.detectors import (
    FastForest,
    IsolationForestDetector,
    RollingZScore,
    StreamMonitor,
    StuckSensorDetector,
    default_monitor,
)


def gaussian(n, seed=0, sigma=1.0, mean=10.0):
    return np.random.default_rng(seed).normal(mean, sigma, n)


def run(det, values, t0=0):
    return [(t0 + i, det.update(t0 + i, float(v))) for i, v in enumerate(values)]


def test_zscore_flags_spike_not_noise():
    det = RollingZScore()
    data = gaussian(3000, seed=1)
    data[2000] += 12
    hits = [t for t, d in run(det, data) if d]
    assert hits == [2000]


def test_zscore_catches_slow_drift_thanks_to_lag():
    det = RollingZScore()
    data = gaussian(400, seed=2)
    data[200:320] += np.linspace(0, 10, 120)  # 10 sigma over two minutes
    hits = [t for t, d in run(det, data) if d]
    assert hits and 200 <= hits[0] < 320


def test_zscore_does_not_lock_out_after_level_shift():
    det = RollingZScore()
    data = gaussian(1000, seed=3)
    data[300:] += 8  # permanent new operating point
    hits = [t for t, d in run(det, data) if d]
    assert hits and hits[0] == 300
    assert max(hits) < 500  # baseline catches up instead of alarming forever


def test_zscore_noise_floor_after_flatline():
    det = RollingZScore()
    data = gaussian(600, seed=4)
    data[200:280] = data[199]  # stuck: window spread collapses
    hits = [t for t, d in run(det, data) if d]
    assert not [t for t in hits if t >= 280]


def test_stuck_detector():
    det = StuckSensorDetector()
    data = gaussian(600, seed=5)
    data[400:460] = data[399]
    hits = [t for t, d in run(det, data) if d]
    assert hits and 400 <= hits[0] <= 415
    assert all(400 <= t < 460 + det.window for t in hits)


def test_fast_forest_matches_sklearn():
    rng = np.random.default_rng(0)
    X = rng.normal(size=(300, 3))
    model = IsolationForest(n_estimators=40, random_state=0).fit(X)
    fast = FastForest(model)
    probe = np.vstack([rng.normal(size=(50, 3)), rng.normal(size=(10, 3)) * 6])
    expected = model.score_samples(probe)
    got = np.array([fast.score(row) for row in probe.tolist()])
    np.testing.assert_allclose(got, expected, rtol=1e-12, atol=1e-12)


def test_iforest_flags_variance_burst():
    det = IsolationForestDetector(seed=0)
    rng = np.random.default_rng(6)
    data = 10 + rng.normal(0, 1, 900)
    data[600:650] = 10 + rng.normal(0, 5, 50)
    hits = [t for t, d in run(det, data) if d]
    assert det.forest is not None
    assert hits and 600 <= hits[0] < 650  # detected while the burst is still on
    assert len([t for t in hits if t < 600]) == 0


def test_monitor_skips_non_finite_values():
    mon = default_monitor()
    assert mon.update(0, math.nan) == []
    assert mon.update(1, math.inf) == []
    assert mon.samples == 2


def test_monitor_aggregates_detectors():
    mon = StreamMonitor([RollingZScore(min_samples=5, gap=0, window=10), StuckSensorDetector(window=3, calibration=3)])
    for i, v in enumerate([1.0, 1.2, 0.9, 1.1, 1.0, 0.8, 1.05, 1.15, 0.95, 1.0]):
        mon.update(i, v)
    hits = mon.update(10, 50.0)
    assert [h.detector for h in hits] == ["zscore"]
