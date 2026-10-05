"""Zeilen für ``raw_messages`` schreiben, gemeinsam für MQTT-Ingestor und SD-Importer.

Geschrieben wird per ``COPY … FROM STDIN``: ein Statement pro Batch statt pro Zeile
(ADR 0006, I5). ``raw_messages`` hat keine Konfliktbehandlung; Duplikate bleiben
erhalten (ADR 0001, A4). ``COPY`` braucht nur das Recht ``INSERT``.
"""

import base64
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Literal

import psycopg
from psycopg import sql

from pipeline.common.decode import join_notes
from pipeline.common.log import exception_type_name

# Beginn von decode_note bei einer Ersatzzeile; der processor erkennt sie daran.
FALLBACK_PREFIX = "Ersatzzeile:"

COLUMNS = (
    "ts_received",
    "source",
    "topic",
    "device_id",
    "import_id",
    "line_no",
    "mqtt_dup",
    "mqtt_retained",
    "payload",
    "decode_note",
)

_COPY = sql.SQL("COPY raw_messages ({}) FROM STDIN").format(
    sql.SQL(", ").join(map(sql.Identifier, COLUMNS))
)


@dataclass(frozen=True, slots=True)
class RawMessage:
    """Eine Zeile von ``raw_messages`` ohne ``id`` (vergibt die DB)."""

    ts_received: datetime
    source: Literal["mqtt", "sd"]
    payload: str
    topic: str | None = None
    device_id: str | None = None
    import_id: int | None = None
    line_no: int | None = None
    mqtt_dup: bool | None = None
    mqtt_retained: bool | None = None
    decode_note: str | None = None

    def as_row(self) -> tuple[object, ...]:
        return tuple(getattr(self, column) for column in COLUMNS)


def copy_raw_messages(conn: psycopg.Connection, rows: Sequence[RawMessage]) -> int:
    """Zeilen in der laufenden Transaktion von ``conn`` schreiben; liefert die Anzahl."""
    if not rows:
        return 0
    with conn.cursor() as cur, cur.copy(_COPY) as copy:
        for row in rows:
            copy.write_row(row.as_row())
    return len(rows)


def fallback_message(row: RawMessage, original: bytes, exc: BaseException) -> RawMessage:
    """Ersatzzeile für eine Zeile, die die DB trotz Dekodierung abgelehnt hat.

    ``payload`` wird Base64 der Originalbytes (nur ASCII), ``device_id`` ``NULL``;
    ``decode_note`` nennt den Grund (plan-mqtt-ingest.md, F3).
    """
    sqlstate = getattr(exc, "sqlstate", None) or "-"
    reason = f"{exception_type_name(exc)}: {exc}".strip()
    note = f"{FALLBACK_PREFIX} {reason} (SQLSTATE {sqlstate}); payload ist Base64"
    return replace(
        row,
        device_id=None,
        payload=base64.b64encode(original).decode("ascii"),
        decode_note=join_notes(note, row.decode_note),
    )
