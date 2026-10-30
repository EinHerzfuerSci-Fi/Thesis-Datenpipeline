"""Neuaufbau der Projektionen der Rohdaten-DB (ADR 0003 F, docs/plan-processor.md 9, P15).

Aufruf: ``python -m pipeline.migrate.rebuild`` als ``migrator`` (im Container
``migrate``; ``uv run tools/dev.py rebuild-raw`` stoppt vorher den ``processor`` und
startet ihn danach). Ablauf:

1. ``pg_try_advisory_lock(PROCESSOR_LOCK_ID)``: Hält ein laufender ``processor`` die
   Sperre, Abbruch.
2. In einer Transaktion: ``TRUNCATE … RESTART IDENTITY`` über alle Tabellen, die der
   ``processor`` schreibt, und ``clock_corrections`` (FK auf ``boots``; ``evaluator``
   gleicht sie wieder ab, ADR 0003 F3); ``imports.status`` von ``complete``/``incomplete``
   zurück auf ``landed``.

Unverändert bleiben ``raw_messages``, ``imports`` (bis auf den Status), ``ingest_events``,
``device_notes``, ``run_notes`` und ``schema_migrations``. Der ``processor`` findet danach
``raw_processing`` leer und verarbeitet alles neu (Durchlauf, Verzugs-Alarme schweigen, O9).
"""

import logging
import sys
from dataclasses import dataclass

import psycopg

from pipeline.common.config import ConfigError, load
from pipeline.common.config.network import NetworkSettings
from pipeline.common.config.pipeline import PROCESSOR_LOCK_ID
from pipeline.common.db import connect
from pipeline.common.log import setup_logging
from pipeline.common.version import pipeline_version
from pipeline.migrate import MigrateRawDbSettings

log = logging.getLogger("pipeline.migrate.rebuild")

# Alle Tabellen mit Schreibrecht für processor (006_grants.sql) plus clock_corrections;
# ein Integrationstest prüft die Liste gegen die Rechte in der DB.
PROJECTION_TABLES = (
    "raw_processing",
    "measurements",
    "tcs_captures",
    "telemetry",
    "alerts",
    "errors",
    "logs",
    "command_acks",
    "commands",
    "device_status",
    "annotations",
    "run_events",
    "run_tags",
    "run_captures",
    "runs",
    "sessions",
    "boots",
    "devices",
    "clock_corrections",
)

_TRUNCATE = (
    "TRUNCATE raw_processing, measurements, tcs_captures, telemetry, alerts, errors, logs,"
    " command_acks, commands, device_status, annotations, run_events, run_tags,"
    " run_captures, runs,"
    " sessions, boots, devices, clock_corrections RESTART IDENTITY"
)


class RebuildError(Exception):
    """Neuaufbau nicht möglich (z. B. ``processor`` läuft noch)."""


@dataclass(frozen=True)
class Rebuilt:
    raw_messages: int
    imports_reset: int


def rebuild(conn: psycopg.Connection) -> Rebuilt:
    """Projektionen leeren; ``conn`` gehört ``migrator`` und ist im ``autocommit``."""
    row = conn.execute("SELECT pg_try_advisory_lock(%s)", (PROCESSOR_LOCK_ID,)).fetchone()
    if not (row and row[0]):
        msg = (
            "Ein processor hält die Sperre; erst stoppen (docker compose stop processor)"
        )
        raise RebuildError(msg)
    try:
        with conn.transaction():
            conn.execute(_TRUNCATE)
            reset = conn.execute(
                "UPDATE imports SET status = 'landed'"
                " WHERE status IN ('complete', 'incomplete')"
            ).rowcount
            total = conn.execute("SELECT count(*) FROM raw_messages").fetchone()
    finally:
        conn.execute("SELECT pg_advisory_unlock(%s)", (PROCESSOR_LOCK_ID,))
    return Rebuilt(total[0] if total else 0, reset)


def main() -> int:
    setup_logging()
    try:
        network = load(NetworkSettings)
        settings = load(MigrateRawDbSettings)
    except ConfigError:
        log.critical("Ungültige Konfiguration", exc_info=True)
        return 1
    log.info("Neuaufbau gestartet", extra={"version": pipeline_version()})
    try:
        with connect(
            network,
            settings,
            user="migrator",
            password=settings.migrator_password,
            autocommit=True,
            application_name="rebuild",
        ) as conn:
            result = rebuild(conn)
    except RebuildError, psycopg.Error:
        log.critical("Neuaufbau abgebrochen", exc_info=True)
        return 1
    log.info(
        "Projektionen geleert; der processor baut sie neu auf",
        extra={
            "raw_messages": result.raw_messages,
            "imports_reset": result.imports_reset,
        },
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
