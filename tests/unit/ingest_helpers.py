"""Hilfen für die Unit-Tests des MQTT-Ingestors."""

from datetime import UTC, datetime

from pipeline.ingest_mqtt.items import Received

DEV = "e6614103e7a1b2c3"
TS = datetime(2026, 10, 5, 12, 0, tzinfo=UTC)


def received(
    payload: bytes = b'{"k":"data"}',
    *,
    topic: str = f"thesis/{DEV}/data",
    mid: int = 1,
    qos: int = 1,
    connection: int = 1,
    dup: bool = False,
    retained: bool = False,
    topic_note: str | None = None,
) -> Received:
    return Received(
        topic=topic,
        payload=payload,
        ts_received=TS,
        dup=dup,
        retained=retained,
        mid=mid,
        qos=qos,
        connection=connection,
        received_at=0.0,
        topic_note=topic_note,
    )
