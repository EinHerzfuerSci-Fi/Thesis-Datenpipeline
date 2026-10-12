"""Nur ein ``processor`` (docs/plan-processor.md P6): Session-Advisory-Lock.

Die Sperre hängt an der Verbindung und fällt mit ihr weg. Der Neuaufbau nimmt dieselbe
Sperre (``PROCESSOR_LOCK_ID``) und bricht ab, solange ein ``processor`` sie hält (P15).
"""

import psycopg

from pipeline.common.config.pipeline import PROCESSOR_LOCK_ID


def try_lock(conn: psycopg.Connection, key: int = PROCESSOR_LOCK_ID) -> bool:
    """Sperre holen, ohne zu warten; ``False``, wenn eine andere Sitzung sie hält."""
    row = conn.execute("SELECT pg_try_advisory_lock(%s)", (key,)).fetchone()
    return bool(row and row[0])
