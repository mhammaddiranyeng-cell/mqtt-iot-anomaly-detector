"""Optional bridge to a real MQTT broker (Mosquitto, EMQX, HiveMQ) via paho-mqtt.

Nothing else in the package needs a network; this module is only imported by
the ``listen`` and ``publish`` CLI commands.
"""

from __future__ import annotations

import time


def _client(client_id: str):
    try:
        import paho.mqtt.client as mqtt
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise SystemExit("paho-mqtt is required for real-broker mode: pip install paho-mqtt") from exc
    return mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)


class PahoBroker:
    """Adapter with the same ``publish``/``subscribe`` surface as InProcessBroker."""

    def __init__(self, host: str = "localhost", port: int = 1883, client_id: str = "iot-anomaly"):
        self.client = _client(client_id)
        self._callbacks: list[tuple[str, object]] = []
        self.client.on_message = self._dispatch
        self.client.on_connect = self._on_connect
        self.client.connect(host, port, keepalive=30)

    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        for pattern, _ in self._callbacks:  # re-subscribe after reconnects
            client.subscribe(pattern, qos=0)

    def _dispatch(self, client, userdata, msg):
        from .broker import topic_matches

        for pattern, cb in self._callbacks:
            if topic_matches(pattern, msg.topic):
                cb(msg.topic, msg.payload)

    def subscribe(self, pattern: str, callback) -> None:
        self._callbacks.append((pattern, callback))
        self.client.subscribe(pattern, qos=0)

    def publish(self, topic: str, payload) -> None:
        self.client.publish(topic, payload, qos=0)

    def loop_forever(self) -> None:
        self.client.loop_forever()

    def loop_start(self) -> None:
        self.client.loop_start()


def replay(simulator, broker: PahoBroker, duration_s: float, speed: float = 10.0) -> int:
    """Publish simulated ESP32 telemetry to a real broker at ``speed`` x real time."""
    broker.loop_start()
    sent, last_ts = 0, 0.0
    for r in simulator.generate(duration_s):
        if r.ts > last_ts:
            time.sleep((r.ts - last_ts) / speed)
            last_ts = r.ts
        broker.publish(r.topic, r.to_payload())
        sent += 1
    return sent
