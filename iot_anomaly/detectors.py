"""Streaming anomaly detectors. Each one sees a single sensor stream.

All detectors share one interface: ``update(ts, value) -> Detection | None``.
They are deliberately complementary:

* :class:`RollingZScore`          - point outliers and drifts away from a rolling baseline
* :class:`StuckSensorDetector`    - flat-lined readings (a z-score can never see these)
* :class:`IsolationForestDetector` - shape changes in local features (variance bursts,
  odd deltas), learned unsupervised from the warm-up window
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass

import numpy as np
from sklearn.ensemble import IsolationForest

EULER_GAMMA = 0.5772156649015329


@dataclass(frozen=True)
class Detection:
    detector: str
    score: float
    reason: str


class RollingZScore:
    """Z-score of each value against a *lagged*, *winsorized* rolling baseline.

    Two details make this work on real process data:

    * **Lag** - the baseline is the ``window`` samples that end ``gap``
      samples ago. A plain rolling window chases a slow drift and never
      fires; a lagged one compares "now" against "a minute ago".
    * **Winsorizing** - an anomalous value enters the baseline clipped to
      ``mean +/- threshold*std``. Dropping it entirely would freeze the
      baseline and lock the detector into alarming forever once the normal
      process moves on; adding it raw would let one spike mask the next.
    * **Noise floor** - the standard deviation is floored at ``floor`` x a
      slow running average of past spreads, so a window whose spread
      collapsed (e.g. just after a stuck sensor recovers) cannot inflate z.
    """

    name = "zscore"

    def __init__(
        self,
        window: int = 60,
        gap: int = 30,
        threshold: float = 5.0,
        min_samples: int = 30,
        floor: float = 0.7,
    ):
        if window < 2 or min_samples < 2 or min_samples > window or gap < 0:
            raise ValueError("need 2 <= min_samples <= window and gap >= 0")
        self.window = window
        self.gap = gap
        self.threshold = threshold
        self.min_samples = min_samples
        self.floor = floor
        self._buf: deque[float] = deque(maxlen=window + gap)
        self._ref_std: float | None = None
        self.last_z: float = 0.0

    def update(self, ts: float, value: float) -> Detection | None:
        if len(self._buf) < self.min_samples + self.gap:
            self._buf.append(value)
            return None
        arr = np.fromiter(self._buf, dtype=float)
        base = arr[: len(arr) - self.gap]
        mean, spread = float(base.mean()), float(base.std(ddof=1))
        ref = spread if self._ref_std is None else self._ref_std
        std = max(spread, self.floor * ref, 1e-9)
        z = (value - mean) / std
        self.last_z = z
        if abs(z) >= self.threshold:
            lim = self.threshold * std
            self._buf.append(min(max(value, mean - lim), mean + lim))
            return Detection(self.name, abs(z), f"z={z:+.1f} vs baseline {mean:.3f}")
        self._ref_std = spread if self._ref_std is None else 0.99 * self._ref_std + 0.01 * spread
        self._buf.append(value)
        return None


class StuckSensorDetector:
    """Flags a stream whose short-term spread collapses far below its usual noise."""

    name = "stuck"

    def __init__(self, window: int = 15, calibration: int = 120, ratio: float = 0.1):
        self.window = window
        self.calibration = calibration
        self.ratio = ratio
        self._buf: deque[float] = deque(maxlen=window)
        self._calib_stds: list[float] = []
        self.baseline_std: float | None = None

    def update(self, ts: float, value: float) -> Detection | None:
        self._buf.append(value)
        if len(self._buf) < self.window:
            return None
        spread = float(np.std(self._buf, ddof=1))
        if self.baseline_std is None:
            self._calib_stds.append(spread)
            if len(self._calib_stds) >= self.calibration:
                self.baseline_std = float(np.median(self._calib_stds))
            return None
        limit = self.ratio * self.baseline_std
        if spread <= limit:
            return Detection(
                self.name,
                self.baseline_std / max(spread, 1e-12),
                f"spread {spread:.2g} over last {self.window} samples (normal {self.baseline_std:.2g})",
            )
        return None


def _avg_path_length(n: np.ndarray | float) -> np.ndarray:
    """Expected path length of an unsuccessful BST search, c(n) in the iForest paper."""
    n = np.asarray(n, dtype=float)
    out = np.zeros_like(n)
    out[n == 2] = 1.0
    big = n > 2
    out[big] = 2.0 * (np.log(n[big] - 1.0) + EULER_GAMMA) - 2.0 * (n[big] - 1.0) / n[big]
    return out


class FastForest:
    """Pure-Python scorer for a fitted :class:`~sklearn.ensemble.IsolationForest`.

    sklearn's ``score_samples`` costs ~1 ms per call because of input
    validation and joblib overhead, which dominates when scoring one MQTT
    message at a time. Walking the fitted trees directly gives identical
    scores (see tests) in tens of microseconds - the difference between
    keeping up with a sensor fleet on a Raspberry Pi or not.
    """

    def __init__(self, model: IsolationForest):
        self.trees = []
        for est, feats in zip(model.estimators_, model.estimators_features_):
            t = est.tree_
            depth = np.zeros(t.node_count)
            for node in range(t.node_count):  # parents precede children
                for child in (t.children_left[node], t.children_right[node]):
                    if child != -1:
                        depth[child] = depth[node] + 1
            leaf_value = depth + _avg_path_length(t.n_node_samples)
            self.trees.append(
                (
                    t.children_left.tolist(),
                    t.children_right.tolist(),
                    [int(feats[f]) if f >= 0 else -1 for f in t.feature],
                    t.threshold.tolist(),
                    leaf_value.tolist(),
                )
            )
        self.norm = len(self.trees) * float(_avg_path_length(np.array([model.max_samples_]))[0])

    def score(self, x: list[float]) -> float:
        """Same as ``IsolationForest.score_samples([x])[0]`` (lower = more anomalous)."""
        total = 0.0
        for left, right, feat, thr, leaf in self.trees:
            node = 0
            while left[node] != -1:
                node = left[node] if x[feat[node]] <= thr[node] else right[node]
            total += leaf[node]
        return -(2.0 ** (-total / self.norm))


class IsolationForestDetector:
    """Unsupervised detector on local shape features of the stream.

    Features per sample (all detrended, so slow process variation is normal):
    residual to the rolling mean, rolling standard deviation and absolute
    step size, each scaled by the noise level seen during warm-up. The forest
    is fitted on the warm-up window; afterwards a sample is anomalous when its
    score is below the lowest warm-up score minus ``margin`` for
    ``consecutive`` samples in a row.
    """

    name = "iforest"

    def __init__(
        self,
        warmup: int = 240,
        window: int = 15,
        n_estimators: int = 64,
        margin: float = 0.02,
        consecutive: int = 3,
        seed: int = 0,
    ):
        self.warmup = warmup
        self.window = window
        self.n_estimators = n_estimators
        self.margin = margin
        self.consecutive = consecutive
        self.seed = seed
        self._buf: deque[float] = deque(maxlen=window)
        self._train: list[list[float]] = []
        self._prev: float | None = None
        self._streak = 0
        self.scale: float = 1.0
        self.forest: FastForest | None = None
        self.threshold: float | None = None

    def _features(self, value: float) -> list[float] | None:
        prev = self._prev
        self._prev = value
        self._buf.append(value)
        if prev is None or len(self._buf) < self.window:
            return None
        arr = np.fromiter(self._buf, dtype=float)
        return [value - float(arr.mean()), float(arr.std(ddof=1)), abs(value - prev)]

    def update(self, ts: float, value: float) -> Detection | None:
        raw = self._features(value)
        if raw is None:
            return None
        if self.forest is None:
            self._train.append(raw)
            if len(self._train) >= self.warmup:
                self._fit()
            return None
        x = [v / self.scale for v in raw]
        score = self.forest.score(x)
        if score < self.threshold:
            self._streak += 1
            if self._streak >= self.consecutive:
                return Detection(
                    self.name,
                    self.threshold - score,
                    f"isolation score {score:.3f} < {self.threshold:.3f} "
                    f"(residual {raw[0]:+.3g}, spread {raw[1]:.3g})",
                )
        else:
            self._streak = 0
        return None

    def _fit(self) -> None:
        train = np.asarray(self._train)
        self.scale = max(float(np.median(train[:, 1])), 1e-9)
        train = train / self.scale
        model = IsolationForest(
            n_estimators=self.n_estimators, max_samples="auto", random_state=self.seed
        ).fit(train)
        self.forest = FastForest(model)
        scores = [self.forest.score(row) for row in train.tolist()]
        self.threshold = min(scores) - self.margin
        self._train = []


class StreamMonitor:
    """Runs a set of detectors over one (device, metric) stream."""

    def __init__(self, detectors: list):
        self.detectors = detectors
        self.samples = 0

    def update(self, ts: float, value: float) -> list[Detection]:
        self.samples += 1
        if not math.isfinite(value):
            return []
        hits = []
        for d in self.detectors:
            hit = d.update(ts, value)
            if hit is not None:
                hits.append(hit)
        return hits


def default_monitor(seed: int = 0) -> StreamMonitor:
    return StreamMonitor([RollingZScore(), StuckSensorDetector(), IsolationForestDetector(seed=seed)])
