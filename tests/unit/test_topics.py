import pytest
from datenspec.topics import TOPICS

from pipeline.common.topics import UNKNOWN, classify

DEV = "e6614103e7a1b2c3"


@pytest.mark.parametrize("spec", TOPICS, ids=lambda t: t.name)
def test_jede_vorlage_wird_erkannt(spec):
    topic = spec.template.format(device_id=DEV, alarm_id="temp_high")
    info = classify(topic)
    assert info.kind == spec.payload
    assert info.name == spec.name
    assert info.sender == spec.sender
    if "{device_id}" in spec.template:
        assert info.device_id == DEV


@pytest.mark.parametrize(
    ("topic", "kind", "device_id", "sender_device_id"),
    [
        (f"thesis/{DEV}/data", "data", DEV, DEV),
        (f"thesis/{DEV}/status", "status", DEV, DEV),
        (f"thesis/{DEV}/cmd/ack", "ack", DEV, DEV),
        (f"thesis/{DEV}/alert/temp_high", "alert", DEV, DEV),
        # Befehl an einen Pico: Absender ist der Laptop.
        (f"thesis/{DEV}/cmd", "cmd", DEV, None),
        ("thesis/all/cmd", "cmd", None, None),
        ("thesis/laptop/tag", "tag", None, None),
        ("thesis/laptop/session", "session", None, None),
    ],
)
def test_geraet_und_absender(topic, kind, device_id, sender_device_id):
    info = classify(topic)
    assert info.kind == kind
    assert info.device_id == device_id
    assert info.sender_device_id == sender_device_id


def test_alarm_id_aus_dem_topic():
    assert classify(f"thesis/{DEV}/alert/humidity_high").alarm_id == "humidity_high"


@pytest.mark.parametrize(
    "topic",
    ["thesis/foo", f"thesis/{DEV}/unbekannt", "thesis/laptop/x", "anderes/topic", ""],
)
def test_unbekannte_topics(topic):
    info = classify(topic)
    assert info.kind == UNKNOWN
    assert info.device_id is None
    assert info.sender is None


@pytest.mark.parametrize(
    "segment", ["E6614103E7A1B2C3", "e6614103e7a1b2c", "e6614103e7a1b2c3x", "laptop"]
)
def test_ungueltiges_geraet_ergibt_keine_device_id(segment):
    info = classify(f"thesis/{segment}/data")
    assert info.kind == "data"
    assert info.device_id is None
    assert info.sender_device_id is None
