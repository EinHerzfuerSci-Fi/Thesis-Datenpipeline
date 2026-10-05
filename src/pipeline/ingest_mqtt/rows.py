"""Empfangene Nachricht → Zeile für ``raw_messages`` (plan-mqtt-ingest.md, Abschnitt 3)."""

from dataclasses import dataclass

from pipeline.common.decode import decode_payload, join_notes
from pipeline.common.raw_store import RawMessage
from pipeline.common.topics import classify
from pipeline.ingest_mqtt.items import Received


@dataclass(frozen=True, slots=True)
class Prepared:
    """Nachricht samt Zeile und Metrik-Label ``kind``."""

    received: Received
    row: RawMessage
    kind: str


def prepare(received: Received) -> Prepared:
    """Dekodieren und ``device_id`` aus dem Topic ableiten; der Inhalt wird nicht geparst.

    ``device_id`` nur bei Topics, die ein Pico sendet (F4): Ein Befehl an einen
    ausgeschalteten Pico soll nicht als dessen ``last_seen`` zählen.
    """
    info = classify(received.topic)
    decoded = decode_payload(received.payload)
    row = RawMessage(
        ts_received=received.ts_received,
        source="mqtt",
        topic=received.topic,
        device_id=info.sender_device_id,
        mqtt_dup=received.dup,
        mqtt_retained=received.retained,
        payload=decoded.text,
        decode_note=join_notes(received.topic_note, decoded.note),
    )
    return Prepared(received, row, info.kind)
