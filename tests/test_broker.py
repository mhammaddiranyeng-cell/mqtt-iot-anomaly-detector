import pytest

from iot_anomaly.broker import InProcessBroker, topic_matches, validate_filter


@pytest.mark.parametrize(
    "pattern,topic,expected",
    [
        ("factory/pump-01/temperature", "factory/pump-01/temperature", True),
        ("factory/+/temperature", "factory/pump-01/temperature", True),
        ("factory/+/+", "factory/pump-01/vibration", True),
        ("factory/+", "factory/pump-01/vibration", False),
        ("factory/#", "factory/pump-01/vibration", True),
        ("factory/#", "factory", True),
        ("#", "anything/at/all", True),
        ("factory/+/temperature", "factory/pump-01/current", False),
        ("alerts/#", "factory/pump-01/current", False),
        ("factory/pump-01", "factory/pump-01/temperature", False),
    ],
)
def test_topic_matches(pattern, topic, expected):
    assert topic_matches(pattern, topic) is expected


@pytest.mark.parametrize("bad", ["", "factory/#/x", "factory/pump+/x", "a/b#"])
def test_invalid_filters_rejected(bad):
    with pytest.raises(ValueError):
        validate_filter(bad)


def test_publish_routes_to_matching_subscribers_only():
    broker = InProcessBroker()
    got = {"all": [], "temp": []}
    broker.subscribe("factory/#", lambda t, p: got["all"].append((t, p)))
    sub = broker.subscribe("factory/+/temperature", lambda t, p: got["temp"].append(t))
    assert broker.publish("factory/pump-01/temperature", '{"value": 1}') == 2
    assert broker.publish("factory/pump-01/current", b"x") == 1
    assert got["all"][0] == ("factory/pump-01/temperature", b'{"value": 1}')
    assert got["temp"] == ["factory/pump-01/temperature"]
    broker.unsubscribe(sub)
    assert broker.publish("factory/pump-01/temperature", "y") == 1
    assert broker.published == 3 and broker.delivered == 4


def test_publish_rejects_wildcards():
    with pytest.raises(ValueError):
        InProcessBroker().publish("factory/+/x", "1")
