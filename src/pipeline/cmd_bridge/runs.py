"""Laufende Messreihen für ``stop`` aus ``runs_current`` (ADR 0011, C-1).

Rolle ``cmd_bridge``, nur ``SELECT`` auf ``runs_current`` (D-2). Eine Verbindung je
Anfrage: Stopps sind selten, eine offene Verbindung bräuchte Überwachung und Neuverbinden.
"""

import logging
from collections.abc import Sequence

import psycopg

from pipeline.common.config.db import RawDbSettings, Target
from pipeline.common.config.network import NetworkSettings
from pipeline.common.config.pipeline import DB_CONNECT_OPTIONS
from pipeline.common.db import DbOutage, connect

log = logging.getLogger(__name__)

# overdue zählt mit: Ohne Ende-Beleg kann die Messreihe noch laufen; ein unpassender
# Stopp ist harmlos (der Pico antwortet rejected).
ACTIVE_RUNS = """
SELECT DISTINCT ON (device_id) device_id::text, run_id
FROM runs_current
WHERE device_id = ANY(%s::text[]) AND effective_state IN ('running', 'overdue')
ORDER BY device_id, run_id DESC
"""


class RunLookupError(Exception):
    """Rohdaten-DB nicht erreichbar oder Abfrage gescheitert."""


class RunLookup:
    def __init__(self, network: NetworkSettings, db: RawDbSettings) -> None:
        self._network = network
        self._db = db
        self._outage = DbOutage(log, Target.RAW)

    def active_runs(self, devices: Sequence[str]) -> dict[str, int]:
        """Jüngste laufende Messreihe je Gerät; Geräte ohne fehlen im Ergebnis."""
        try:
            with connect(
                self._network,
                self._db,
                autocommit=True,
                application_name="cmd_bridge",
                **DB_CONNECT_OPTIONS,
            ) as conn:
                rows = conn.execute(ACTIVE_RUNS, (list(devices),)).fetchall()
        except psycopg.Error as exc:
            self._outage.failed(exc)
            raise RunLookupError(str(exc)) from exc
        self._outage.recovered()
        return dict(rows)
