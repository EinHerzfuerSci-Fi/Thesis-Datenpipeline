"""Unverarbeitete Nachrichten abholen (docs/plan-processor.md 4.2, P2).

- **Fenster** (jede Runde): Anti-Join nur über ``ts_received >= now() - W``; TimescaleDB
  schließt ältere Chunks zur Laufzeit aus.
- **Durchlauf** (beim Start, nach jedem Neuverbinden, periodisch): ohne Fenster, mit
  Cursor ``(ts_received, id)``; Ordered Append liest die Chunks ab dem Cursor der Reihe
  nach, ein Durchlauf liest ``raw_messages`` also einmal ganz.

Beide sortieren nach ``(ts_received, id)`` (4.4).
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import LiteralString

import psycopg

from pipeline.processing.rows import RawRow

_COLUMNS: LiteralString = (
    "m.id, m.ts_received, m.source, m.payload, m.topic, m.device_id, m.import_id,"
    " m.line_no, m.mqtt_dup, m.mqtt_retained, m.decode_note"
)
_UNPROCESSED: LiteralString = (
    " AND NOT EXISTS (SELECT 1 FROM raw_processing p"
    " WHERE p.raw_id = m.id AND p.ts_received = m.ts_received)"
    " ORDER BY m.ts_received, m.id LIMIT %s"
)
_WINDOW: LiteralString = (
    "SELECT " + _COLUMNS + " FROM raw_messages m"  # noqa: S608 (nur Literale)
    " WHERE m.ts_received >= now() - %s::interval" + _UNPROCESSED
)
_AFTER: LiteralString = (
    "SELECT " + _COLUMNS + " FROM raw_messages m"  # noqa: S608 (nur Literale)
    " WHERE (m.ts_received, m.id) > (%s, %s)" + _UNPROCESSED
)


@dataclass(frozen=True, slots=True)
class Cursor:
    """Letzte Nachricht, die ein Durchlauf gelesen hat."""

    ts_received: datetime
    id: int

    @classmethod
    def after(cls, row: RawRow) -> Cursor:
        return cls(row.ts_received, row.id)


SWEEP_START = Cursor(datetime(1970, 1, 1, tzinfo=UTC), 0)


def fetch_window(conn: psycopg.Connection, window: timedelta, limit: int) -> list[RawRow]:
    return [RawRow(*row) for row in conn.execute(_WINDOW, (window, limit)).fetchall()]


def fetch_after(conn: psycopg.Connection, cursor: Cursor, limit: int) -> list[RawRow]:
    rows = conn.execute(_AFTER, (cursor.ts_received, cursor.id, limit)).fetchall()
    return [RawRow(*row) for row in rows]


# Für die Verzugs-Gauges (8.1, P4): Aggregat je Quelle über das Fenster bzw. alles.

_NOT_PROCESSED: LiteralString = (
    " AND NOT EXISTS (SELECT 1 FROM raw_processing p"
    " WHERE p.raw_id = m.id AND p.ts_received = m.ts_received)"
    " GROUP BY m.source"
)
_BACKLOG_WINDOW: LiteralString = (
    "SELECT m.source, count(*), min(m.ts_received) FROM raw_messages m"  # noqa: S608
    " WHERE m.ts_received >= now() - %s::interval" + _NOT_PROCESSED
)
_BACKLOG_ALL: LiteralString = (
    "SELECT m.source, count(*), min(m.ts_received) FROM raw_messages m"  # noqa: S608
    " WHERE true" + _NOT_PROCESSED
)


def backlog_window(
    conn: psycopg.Connection, window: timedelta
) -> list[tuple[str, int, datetime]]:
    return conn.execute(_BACKLOG_WINDOW, (window,)).fetchall()


def backlog_all(conn: psycopg.Connection) -> list[tuple[str, int, datetime]]:
    return conn.execute(_BACKLOG_ALL).fetchall()


def nothing_processed(conn: psycopg.Connection) -> bool:
    """``raw_processing`` ist leer: nach einem Neuaufbau (oder bei frischer DB)."""
    row = conn.execute("SELECT NOT EXISTS (SELECT 1 FROM raw_processing)").fetchone()
    return bool(row and row[0])
