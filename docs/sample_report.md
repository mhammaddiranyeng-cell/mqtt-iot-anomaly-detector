# Anomaly detection report

8 simulated ESP32 sensors x 3600 s @ 1 Hz = 28800 MQTT messages, seed 42, processed in 17.58 s (1,639 msg/s). 51 alerts published to `alerts/#`, 396 duplicate detections suppressed by the 30 s cooldown.

## Alerts vs injected faults

| Metric | Value |
|---|---|
| Fault events | 32 |
| Detected | 31 |
| Recall (event) | 0.97 |
| Alerts raised | 51 |
| False alarms | 5 |
| Precision (alert) | 0.90 |
| F1 | 0.93 |
| Mean detection latency (s) | 10.5 |

## By fault type

| Fault | Events | Detected | Recall | Mean latency (s) |
|---|---|---|---|---|
| spike | 12 | 12 | 1.00 | 0.0 |
| drift | 5 | 4 | 0.80 | 53.0 |
| stuck | 7 | 7 | 1.00 | 12.7 |
| noise_burst | 8 | 8 | 1.00 | 2.9 |

## Each detector on its own (raw detections, no cooldown)

| Detector | Recall | Precision | Detections |
|---|---|---|---|
| iforest | 0.22 | 0.97 | 69 |
| stuck | 0.22 | 1.00 | 226 |
| zscore | 0.78 | 0.82 | 175 |
