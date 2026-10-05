import pytest
from ingest_helpers import DEV, TS, received

from pipeline.ingest_mqtt.rows import prepare


@pytest.mark.parametrize(
    ("topic", "kind", "device_id"),
    [
        (f"thesis/{DEV}/data", "data", DEV),
        (f"thesis/{DEV}/status", "status", DEV),
        (f"thesis/{DEV}/alert/temp_high", "alert", DEV),
        (f"thesis/{DEV}/cmd/ack", "ack", DEV),
        # Befehl an einen Pico: kein Lebenszeichen des Picos (F4).
        (f"thesis/{DEV}/cmd", "cmd", None),
        ("thesis/all/cmd", "cmd", None),
        ("thesis/laptop/tag", "tag", None),
        ("thesis/foo/bar", "unknown", None),
        ("thesis/NICHTHEX/data", "data", None),
    ],
)
def test_zeile_je_topic(topic, kind, device_id):
    p = prepare(received(topic=topic, dup=True, retained=True))
    assert p.kind == kind
    assert p.row.device_id == device_id
    assert p.row.topic == topic
    assert p.row.source == "mqtt"
    assert p.row.ts_received == TS
    assert p.row.mqtt_dup is True
    assert p.row.mqtt_retained is True
    assert p.row.import_id is None
    assert p.row.line_no is None


def test_payload_unveraendert():
    p = prepare(received(b'{"k":"data","x":"\xc3\xa4"}'))
    assert p.row.payload == '{"k":"data","x":"ä"}'
    assert p.row.decode_note is None


def test_klartext_status():
    p = prepare(received(b"offline", topic=f"thesis/{DEV}/status", retained=True))
    assert p.row.payload == "offline"


def test_vermerke_von_topic_und_payload():
    p = prepare(received(b"{\x00}", topic_note="Topic: x"))
    assert p.row.payload == "{}"
    assert p.row.decode_note == "Topic: x; 1 NUL-Bytes entfernt"
