# mqtt-iot-anomaly-detector

[![CI](https://github.com/mhammaddiranyeng-cell/mqtt-iot-anomaly-detector/actions/workflows/ci.yml/badge.svg)](https://github.com/mhammaddiranyeng-cell/mqtt-iot-anomaly-detector/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.12-blue)
![License](https://img.shields.io/badge/license-MIT-green)

Streaming anomaly detection for MQTT sensor fleets. It subscribes to ESP32 telemetry,
runs three complementary detectors on every stream, and publishes de-duplicated alerts back onto the bus.
It also scores itself against labelled fault injections, so every tuning change shows up as a recall, precision and latency number instead of a guess.

Everything runs offline. A built-in fleet simulator and an in-process MQTT broker stand in for the hardware and Mosquitto. The same pipeline connects to a real broker with one flag.

## The problem

On a small plant floor (pumps, conveyors, a compressor), the cheap sensors fail in ways that a fixed
`if temp > 80` threshold either misses or floods with alarms:

| Fault | What it looks like | Typical cause |
|---|---|---|
| **spike** | 1–3 samples far off the signal | EMI, loose connector |
| **drift** | slow ramp away from normal | fouling, calibration loss, early overheating |
| **stuck** | reading freezes at one value | dead ADC, hung firmware. A threshold **never** fires on this |
| **noise_burst** | same mean, 4× the variance | bearing wear, cavitation |

Normal process variation also moves the signal slowly, so a static limit is either too tight or too loose.

## How it works

```mermaid
flowchart LR
    subgraph Edge["ESP32 publishers (or simulator)"]
        S1[pump-01<br/>temp · vibration · current]
        S2[conveyor-02<br/>temp · vibration · current]
        S3[compressor-03<br/>pressure · temp]
    end
    S1 & S2 & S3 -- "factory/&lt;device&gt;/&lt;metric&gt;<br/>{ts, value, unit}" --> B((MQTT broker<br/>in-process or Mosquitto))
    B --> P[AnomalyPipeline<br/>one StreamMonitor per stream]
    P --> Z[RollingZScore<br/>lagged + winsorized]
    P --> K[StuckSensorDetector]
    P --> F[IsolationForest<br/>local shape features]
    Z & K & F --> A[AlertManager<br/>severity · 30 s cooldown]
    A -- "alerts/&lt;device&gt;/&lt;metric&gt;" --> B
    A --> J[(alerts.jsonl)]
    A --> C[console]
```

**Detectors, and why each one is there**

* **`RollingZScore`** compares each value with a baseline, and that baseline has three properties:
  * It is **lagged**: the window ends 30 samples ago. A plain rolling window keeps up with a slow drift, so it never fires on one. The lagged window compares *now* with *a minute ago*.
  * It is **winsorized**: an anomalous value enters the baseline clipped to `mean ± 5σ`. If anomalous values were dropped, the baseline would freeze and the detector would alarm forever once the process moved on. If they went in raw, one spike would hide the next.
  * It has a **noise floor**: σ can't fall below 0.7× its long-run average. Without that, the collapsed spread just after a stuck sensor recovers would inflate every z-score.
* **`StuckSensorDetector`** learns each sensor's normal short-term spread during calibration. It flags the stream when the spread falls under 10% of that value. A z-score can never see this fault.
* **`IsolationForestDetector`** is fitted unsupervised on the warm-up window of each stream. It works on detrended features (the residual to the rolling mean, the rolling σ and the step size), so slow process variation counts as normal. It catches **variance bursts** that leave the mean unchanged.
  It scores samples with `FastForest`, a pure-Python walk over the fitted sklearn trees. The scores are bit-for-bit identical to `score_samples` (unit-tested), and it avoids the ~1 ms validation overhead that sklearn adds to every single-sample call.

**Alerts.** `AlertManager` keeps one alert per fault: repeats on the same stream within 30 s are suppressed unless their severity rises.
An alert is **critical** when two detectors agree, when |z| ≥ 8, or when the sensor is stuck (a dead sensor blinds every interlock downstream).
Alerts go to `alerts/<device>/<metric>` for a SCADA/HMI, a Node-RED flow or a PLC gateway, and to JSONL and the console.

**Scoring.** Faults are events, so they are scored as events. An event counts as detected if any alert on its stream lands in `[start, end + 10 s]`. An alert counts as a false alarm if it lands in no event window.

## Example output

`python -m iot_anomaly simulate --duration 3600 --seed 42` (excerpt):

```text
t=    574s CRIT pump-01/vibration: [stuck] spread 0.004 over last 15 samples (normal 0.077)
t=    683s WARN conveyor-02/temperature: [zscore] z=+7.6 vs baseline 38.038
t=    836s CRIT conveyor-02/current: [zscore] z=-7.9 vs baseline 5.011; [iforest] isolation score -0.725 < -0.708 (residual -0.723, spread 0.323)
t=    933s CRIT conveyor-02/vibration: [zscore] z=+5.1 vs baseline 1.542; [iforest] isolation score -0.773 < -0.688 (residual +0.327, spread 0.182)
```

Results from that run (the full report is in [`docs/sample_report.md`](docs/sample_report.md)):

| Metric | Value |
|---|---|
| Fault events | 32 |
| Recall (event) | **0.97** |
| Precision (alert) | **0.90** |
| False alarms in 1 h × 8 sensors | 5 |
| Mean detection latency | 10.5 s |

| Fault | Recall | Mean latency (s) |
|---|---|---|
| spike | 1.00 | 0.0 |
| drift | 0.80 | 53.0 |
| stuck | 1.00 | 12.7 |
| noise_burst | 1.00 | 2.9 |

| Detector alone | Recall | Precision |
|---|---|---|
| zscore | 0.78 | 0.82 |
| stuck | 0.22 | 1.00 |
| iforest | 0.22 | 0.97 |

No single detector exceeds 0.78 recall on its own, but together they reach 0.97. That gap is the reason to run an ensemble. Slow drifts are the hardest fault: a ramp that stays under ~5σ within the lag window is deliberately ignored, because that is also what normal process variation looks like.

## Quick start

```bash
git clone https://github.com/mhammaddiranyeng-cell/mqtt-iot-anomaly-detector
cd mqtt-iot-anomaly-detector
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Offline: simulated fleet -> in-process broker -> detectors -> scored report
python -m iot_anomaly simulate --duration 3600 --report report.md --alerts alerts.jsonl

pytest -q
```

### With a real broker (e.g. Mosquitto on a Raspberry Pi)

```bash
mosquitto -v                                              # terminal 1
python -m iot_anomaly listen --host localhost             # terminal 2: detect + publish alerts
python -m iot_anomaly publish --host localhost --speed 20 # terminal 3: simulated ESP32 fleet
mosquitto_sub -t 'alerts/#' -v                            # watch alerts
```

To use real hardware, flash [`firmware/esp32_publisher.ino`](firmware/esp32_publisher.ino) (PubSubClient). It publishes the same `factory/<device>/<metric>` JSON contract.

### As a library

```python
from iot_anomaly import AnomalyPipeline, InProcessBroker
from iot_anomaly.alerts import AlertManager, ConsoleSink

broker = InProcessBroker()
pipeline = AnomalyPipeline(alert_manager=AlertManager(sinks=[ConsoleSink()]))
pipeline.attach(broker, "factory/+/+")
broker.publish("factory/pump-01/temperature", '{"ts": 0, "value": 45.2, "unit": "C"}')
```

## Project layout

```text
iot_anomaly/
  broker.py       in-process MQTT broker with + / # wildcard matching
  simulator.py    ESP32 fleet simulator with labelled fault injection
  detectors.py    RollingZScore, StuckSensorDetector, IsolationForest (+ FastForest scorer)
  alerts.py       severity, cooldown/de-dup, console / JSONL / MQTT sinks
  pipeline.py     topic parsing, payload validation, per-stream monitors
  evaluate.py     event-level recall / precision / latency + Markdown report
  mqtt_bridge.py  paho-mqtt adapter for real brokers
  cli.py          simulate | listen | publish
firmware/         ESP32 Arduino publisher sketch
tests/            44 pytest tests, run in GitHub Actions
```

## Tech

Python 3.12 · NumPy · scikit-learn (IsolationForest) · paho-mqtt · MQTT · ESP32 (Arduino / PubSubClient) · pytest · GitHub Actions

## Related

* [RiverExtract](https://github.com/mhammaddiranyeng-cell/RiverExtract): YOLOv8 waste sorting on a Raspberry Pi and PLC. This detector is the kind of health monitor that sits beside a line like that one.
* [modbus-mcp-guard](https://github.com/mhammaddiranyeng-cell/modbus-mcp-guard): safe, read-only access to PLC data for AI agents.

## License

MIT
