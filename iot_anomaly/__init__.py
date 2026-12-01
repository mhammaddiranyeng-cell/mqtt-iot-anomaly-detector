"""Streaming anomaly detection for MQTT IoT sensor fleets."""

from .alerts import Alert, AlertManager
from .broker import InProcessBroker, topic_matches
from .detectors import IsolationForestDetector, RollingZScore, StreamMonitor, StuckSensorDetector
from .pipeline import AnomalyPipeline
from .simulator import AnomalyEvent, FleetSimulator, SensorSpec

__all__ = [
    "Alert", "AlertManager", "AnomalyEvent", "AnomalyPipeline", "FleetSimulator",
    "InProcessBroker", "IsolationForestDetector", "RollingZScore", "SensorSpec",
    "StreamMonitor", "StuckSensorDetector", "topic_matches",
]
__version__ = "0.1.0"
