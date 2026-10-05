"""``copy_raw_messages`` gegen die echte Rohdaten-DB, angemeldet als ``ingestor``."""

import base64
from dataclasses import replace
from datetime import UTC, datetime

import psycopg
import pytest

from pipeline.common.raw_store import (
    FALLBACK_PREFIX,
    RawMessage,
    copy_raw_messages,
    fallback_message,
)

pytestmark = pytest.mark.integration

TS = datetime(2026, 10, 5, 12, 0, tzinfo=UTC)
DEV = "e6614103e7a1b2c3"


BASE = RawMessage(
    ts_received=TS,
    source="mqtt",
    payload='{"k":"data"}',
    topic=f"thesis/{DEV}/data",
    device_id=DEV,
    mqtt_dup=False,
    mqtt_retained=False,
)


def mqtt_row(**changes) -> RawMessage:
    return replace(BASE, **changes)


def test_copy_als_ingestor(raw_db):
    rows = [
        mqtt_row(),
        mqtt_row(topic=f"thesis/{DEV}/status", payload="online", mqtt_retained=True),
        mqtt_row(topic="thesis/laptop/tag", device_id=None, decode_note="x"),
    ]
    with raw_db.connect("ingestor") as conn, conn.transaction():
        assert copy_raw_messages(conn, rows) == 3

    with raw_db.connect() as conn:
        stored = conn.execute(
            "SELECT ts_received, source, topic, device_id, import_id, line_no, mqtt_dup,"
            " mqtt_retained, payload, decode_note FROM raw_messages ORDER BY id"
        ).fetchall()
    assert stored == [r.as_row() for r in rows]


def test_leerer_batch(raw_db):
    with raw_db.connect("ingestor") as conn:
        assert copy_raw_messages(conn, []) == 0


@pytest.mark.parametrize(
    ("row", "error"),
    [
        (mqtt_row(device_id="nicht-hex"), psycopg.IntegrityError),
        (mqtt_row(payload="a\x00b"), psycopg.DataError),
        (mqtt_row(topic=None), psycopg.IntegrityError),
    ],
    ids=["device_id", "nul", "topic"],
)
def test_abgelehnte_zeile_und_ersatzzeile(raw_db, row, error):
    with (
        pytest.raises(error) as caught,
        raw_db.connect("ingestor") as conn,
        conn.transaction(),
    ):
        copy_raw_messages(conn, [mqtt_row(), row])
    assert raw_db.scalar("SELECT count(*) FROM raw_messages") == 0

    # Die Ersatzzeile lässt sich speichern, sofern nur device_id oder payload stören.
    fallback = fallback_message(row, b"\xffroh", caught.value)
    if row.topic is None:
        return
    with raw_db.connect("ingestor") as conn, conn.transaction():
        copy_raw_messages(conn, [fallback])
    payload, note, device = (
        raw_db.connect()
        .execute("SELECT payload, decode_note, device_id FROM raw_messages")
        .fetchone()
    )
    assert base64.b64decode(payload) == b"\xffroh"
    assert note.startswith(FALLBACK_PREFIX)
    assert device is None


def test_ingestor_darf_nur_anlanden(raw_db):
    with (
        pytest.raises(psycopg.errors.InsufficientPrivilege),
        raw_db.connect("ingestor") as conn,
    ):
        conn.execute(
            "INSERT INTO devices (device_id, first_seen) VALUES (%s, now())", (DEV,)
        )
