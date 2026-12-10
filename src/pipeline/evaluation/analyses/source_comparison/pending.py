"""Welche Boots einen neuen Datenstand haben (ADR 0013, C1, C4; plan-abgleich.md 4.1).

Datenstand eines Boots = alle abgeschlossenen Importe mit Zeilen dieses Boots. Importe
ändern sich nie; der Stand wächst also nur. Gesucht wird deshalb nur in Importen, die in
keinem gültigen Ergebnis der aktuellen Version vorkommen, und der Stand eines Boots ist der
alte Stand plus die neuen Importe. Dazu kommen Boots, deren letztes Ergebnis ``error`` ist:
Ihr Import kann über einen anderen Boot schon als gesehen gelten.
"""

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime

import psycopg

type BootKey = tuple[str, int]

# Importe, die der processor abgeschlossen hat (ADR 0009); failed enthält keine Zeilen.
_UNSEEN_IMPORTS_SQL = """
SELECT import_id, imported_at
FROM imports
WHERE status IN ('complete', 'incomplete')
  AND NOT (import_id = ANY(%(seen)s))
ORDER BY import_id
"""

# ts_received = imported_at (ADR 0012): Damit liest TimescaleDB nur die Chunks der Importe.
_BOOTS_OF_IMPORTS_SQL = """
SELECT DISTINCT m.import_id, p.device_id, p.boot_id
FROM raw_messages m
JOIN raw_processing p ON p.raw_id = m.id AND p.ts_received = m.ts_received
WHERE m.import_id = ANY(%(ids)s)
  AND m.ts_received = ANY(%(ts)s)
  AND p.device_id IS NOT NULL
  AND p.boot_id IS NOT NULL
"""

_OK_STATES_SQL = """
SELECT device_id, boot_id, import_ids
FROM source_comparisons
WHERE analysis_version = %(version)s AND status = 'ok'
"""

_LATEST_ERRORS_SQL = """
SELECT device_id, boot_id, import_ids
FROM (
    SELECT DISTINCT ON (device_id, boot_id) device_id, boot_id, status, import_ids
    FROM source_comparisons
    WHERE analysis_version = %(version)s
    ORDER BY device_id, boot_id, compared_at DESC, comparison_id DESC
) latest
WHERE status = 'error'
"""


@dataclass(frozen=True)
class PendingBoot:
    device_id: str
    boot_id: int
    import_ids: tuple[int, ...]
    """Datenstand, aufsteigend."""


def pending_boots(
    raw: psycopg.Connection, results: psycopg.Connection, version: str
) -> list[PendingBoot]:
    """Boots, für die es kein gültiges Ergebnis mit ihrem aktuellen Datenstand gibt."""
    known: dict[BootKey, set[frozenset[int]]] = defaultdict(set)
    previous: dict[BootKey, set[int]] = defaultdict(set)
    for device_id, boot_id, ids in results.execute(_OK_STATES_SQL, {"version": version}):
        known[device_id, boot_id].add(frozenset(ids))
        previous[device_id, boot_id].update(ids)
    seen = sorted({i for ids in previous.values() for i in ids})

    failed: dict[BootKey, set[int]] = {
        (device_id, boot_id): set(ids)
        for device_id, boot_id, ids in results.execute(
            _LATEST_ERRORS_SQL, {"version": version}
        )
    }

    unseen: list[tuple[int, datetime]] = raw.execute(
        _UNSEEN_IMPORTS_SQL, {"seen": seen}
    ).fetchall()
    new: dict[BootKey, set[int]] = defaultdict(set)
    if unseen:
        params = {"ids": [i for i, _ in unseen], "ts": sorted({t for _, t in unseen})}
        for import_id, device_id, boot_id in raw.execute(_BOOTS_OF_IMPORTS_SQL, params):
            new[device_id, boot_id].add(import_id)

    result = []
    for key in sorted(new.keys() | failed.keys()):
        state = previous[key] | new.get(key, set()) | failed.get(key, set())
        if frozenset(state) in known[key]:
            continue
        result.append(PendingBoot(key[0], key[1], tuple(sorted(state))))
    return result
