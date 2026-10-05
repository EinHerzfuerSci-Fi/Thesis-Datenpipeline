"""``ingest_events`` schreiben (ADR 0004, G2, angepasst durch ADR 0006).

``ts`` ist der Zeitpunkt des Ereignisses im Ingestor, nicht der des Schreibens: gleiche
Uhr wie ``raw_messages.ts_received``, damit die View ``ingest_connections`` Ereignisse
und Nachrichten vergleichen kann.
"""

from collections.abc import Sequence
from uuid import UUID

import psycopg

from pipeline.ingest_mqtt.items import IngestEvent

_INSERT = (
    "INSERT INTO ingest_events (ts, ingest_run_id, event, reason, session_present)"
    " VALUES (%s, %s, %s, %s, %s)"
)


def insert_events(
    conn: psycopg.Connection, run_id: UUID, events: Sequence[IngestEvent]
) -> None:
    """Ereignisse in der laufenden Transaktion von ``conn`` schreiben."""
    if not events:
        return
    with conn.cursor() as cur:
        cur.executemany(
            _INSERT,
            [(e.ts, run_id, e.event, e.reason, e.session_present) for e in events],
        )
