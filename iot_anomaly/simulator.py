"""Simulated ESP32 sensor publishers with labelled, injected faults.

Each sensor produces ``base + slow sinusoidal process variation + Gaussian
noise`` once per sample period. After a warm-up the simulator injects four
fault types seen on real plant floors:

* ``spike``       - 1-3 samples far off the signal (EMI, loose connector)
* ``drift``       - a slow ramp away from normal (fouling, calibration loss)
* ``stuck``       - the reading freezes at one value (dead ADC, hung firmware)
* ``noise_burst`` - same mean, much higher variance (bearing wear, cavitation)

Every injected event is recorded as an :class:`AnomalyEvent` so detectors
can be scored against ground truth.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from typing import Iterator

import numpy as np

ANOMALY_KINDS = ("spike", "drift", "stuck", "noise_burst")


@dataclass(frozen=True)
class SensorSpec:
    device: str
    metric: str
    unit: str
    base: float
    noise: float
    amplitude: float = 0.0  # slow process variation, in units
    period_s: float = 900.0

    @property
    def topic(self) -> str:
        return f"factory/{self.device}/{self.metric}"


DEFAULT_FLEET: tuple[SensorSpec, ...] = (
    SensorSpec("pump-01", "temperature", "C", 45.0, 0.25, 0.8),
    SensorSpec("pump-01", "vibration", "mm/s", 2.1, 0.08, 0.2),
    SensorSpec("pump-01", "current", "A", 8.5, 0.10, 0.4),
    SensorSpec("conveyor-02", "temperature", "C", 38.0, 0.20, 0.6),
    SensorSpec("conveyor-02", "vibration", "mm/s", 1.4, 0.06, 0.15),
    SensorSpec("conveyor-02", "current", "A", 5.2, 0.08, 0.3),
    SensorSpec("compressor-03", "pressure", "bar", 7.2, 0.05, 0.15),
    SensorSpec("compressor-03", "temperature", "C", 60.0, 0.30, 1.0),
)


@dataclass(frozen=True)
class AnomalyEvent:
    device: str
    metric: str
    kind: str
    start: float
    end: float  # inclusive timestamp of the last affected sample

    def contains(self, ts: float, grace: float = 0.0) -> bool:
        return self.start <= ts <= self.end + grace


@dataclass
class Reading:
    ts: float
    device: str
    metric: str
    value: float
    unit: str

    @property
    def topic(self) -> str:
        return f"factory/{self.device}/{self.metric}"

    def to_payload(self) -> str:
        return json.dumps({"ts": self.ts, "value": round(self.value, 4), "unit": self.unit})


@dataclass
class FleetSimulator:
    """Deterministic multi-sensor simulator. Same seed -> same data and faults."""

    fleet: tuple[SensorSpec, ...] = DEFAULT_FLEET
    seed: int = 42
    sample_period_s: float = 1.0
    warmup_s: float = 300.0
    events_per_sensor: int = 4
    kinds: tuple[str, ...] = ANOMALY_KINDS
    events: list[AnomalyEvent] = field(default_factory=list, init=False)

    def __post_init__(self) -> None:
        unknown = set(self.kinds) - set(ANOMALY_KINDS)
        if unknown:
            raise ValueError(f"unknown anomaly kinds: {sorted(unknown)}")

    # -- fault schedule -------------------------------------------------
    def _schedule(self, rng: np.random.Generator, spec: SensorSpec, n_samples: int) -> list[AnomalyEvent]:
        dt = self.sample_period_s
        first = int(self.warmup_s / dt)
        if n_samples - first < 200 or self.events_per_sensor == 0:
            return []
        # Split the post-warm-up span into equal slots, one event per slot,
        # so events never overlap and there is clean data between them.
        slots = np.linspace(first, n_samples, self.events_per_sensor + 1).astype(int)
        events = []
        for a, b in zip(slots[:-1], slots[1:]):
            kind = str(rng.choice(self.kinds))
            length = {
                "spike": int(rng.integers(1, 4)),
                "drift": int(rng.integers(60, 121)),
                "stuck": int(rng.integers(30, 61)),
                "noise_burst": int(rng.integers(30, 61)),
            }[kind]
            room = (b - a) - length - 60  # keep >= 60 clean samples after it
            if room <= 30:
                continue
            start = a + 30 + int(rng.integers(0, room - 30 + 1))
            events.append(
                AnomalyEvent(spec.device, spec.metric, kind, start * dt, (start + length - 1) * dt)
            )
        return events

    # -- signal generation ---------------------------------------------
    def generate(self, duration_s: float) -> list[Reading]:
        """Generate all readings for ``duration_s`` seconds, time-ordered."""
        rng = np.random.default_rng(self.seed)
        n = int(duration_s / self.sample_period_s)
        self.events = []
        streams: list[list[Reading]] = []
        for spec in self.fleet:
            events = self._schedule(rng, spec, n)
            self.events.extend(events)
            streams.append(list(self._stream(rng, spec, n, events)))
        # Interleave by timestamp like real concurrent publishers.
        return [stream[i] for i in range(n) for stream in streams]

    def _stream(
        self, rng: np.random.Generator, spec: SensorSpec, n: int, events: list[AnomalyEvent]
    ) -> Iterator[Reading]:
        dt = self.sample_period_s
        phase = rng.uniform(0, 2 * math.pi)
        noise = rng.normal(0.0, spec.noise, n)
        sign = {id(e): rng.choice([-1.0, 1.0]) for e in events}
        mags = {id(e): rng.uniform(7.0, 12.0) for e in events}
        last_value = spec.base
        for i in range(n):
            ts = i * dt
            value = (
                spec.base
                + spec.amplitude * math.sin(2 * math.pi * ts / spec.period_s + phase)
                + noise[i]
            )
            for e in events:
                if not e.contains(ts):
                    continue
                s, m = sign[id(e)], mags[id(e)]
                if e.kind == "spike":
                    value += s * m * spec.noise
                elif e.kind == "drift":
                    frac = (ts - e.start + dt) / (e.end - e.start + dt)
                    value += s * frac * m * spec.noise
                elif e.kind == "stuck":
                    value = last_value
                elif e.kind == "noise_burst":
                    value += noise[i] * 4.0
            last_value = value
            yield Reading(ts, spec.device, spec.metric, float(value), spec.unit)

    def publish_all(self, broker, duration_s: float) -> int:
        """Publish every reading to ``broker`` (anything with ``publish``)."""
        count = 0
        for r in self.generate(duration_s):
            broker.publish(r.topic, r.to_payload())
            count += 1
        return count
