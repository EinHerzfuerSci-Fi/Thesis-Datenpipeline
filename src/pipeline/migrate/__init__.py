"""Datenbank anlegen und migrieren, siehe docs/adr/0001-rohdaten-db.md (E1, E2).

Ablauf pro Datenbank:

1. Bootstrap als Superuser: ``<dir>/bootstrap.sql`` bei jedem Lauf ausführen (idempotent),
   danach die Passwörter der Rollen aus der Umgebung setzen.
2. Migrationen als ``migrator``: jede noch nicht angewendete Datei aus
   ``<dir>/migrations/`` in einer eigenen Transaktion anwenden und mit SHA-256 in
   ``schema_migrations`` festhalten. Eine bereits angewendete Datei darf sich nicht
   ändern; nur vorwärts.
"""

import hashlib
import logging
import re
import time
from pathlib import Path

from psycopg import sql
from pydantic import SecretStr
from pydantic_settings import SettingsConfigDict

from pipeline.common.config import load
from pipeline.common.config.db import (
    DbSettings,
    Password,
    RawDbSettings,
    ResultsDbSettings,
    Target,
)
from pipeline.common.config.network import NetworkSettings
from pipeline.common.db import connect

log = logging.getLogger(__name__)

MIGRATION_FILE = re.compile(r"^\d{3}_.+\.sql$")

# Beliebige, feste Kennung für pg_advisory_lock; verhindert parallele Läufe.
LOCK_ID = 2026_0930

CREATE_SCHEMA_MIGRATIONS = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    filename text PRIMARY KEY,
    sha256 text NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
)
"""


class MigrationError(Exception):
    """Abbruch: Dateien und Datenbank passen nicht zusammen."""


class MigrateDbSettings(DbSettings):
    """Zugangsdaten für ``migrate``: ``user``/``password`` sind der Superuser des Containers
    (POSTGRES_USER), nur für den Bootstrap; dazu die Passwörter der Rollen.
    """

    migrator_password: Password

    def role_passwords(self) -> dict[str, SecretStr]:
        return {"migrator": self.migrator_password}


class MigrateRawDbSettings(MigrateDbSettings, RawDbSettings):
    model_config = SettingsConfigDict(
        env_prefix="RAW_DB_", env_file=".env", extra="ignore"
    )

    ingestor_password: Password
    processor_password: Password
    evaluator_password: Password
    grafana_ro_password: Password
    cmd_bridge_password: Password

    def role_passwords(self) -> dict[str, SecretStr]:
        return {
            "migrator": self.migrator_password,
            "ingestor": self.ingestor_password,
            "processor": self.processor_password,
            "evaluator": self.evaluator_password,
            "grafana_ro": self.grafana_ro_password,
            "cmd_bridge": self.cmd_bridge_password,
        }


class MigrateResultsDbSettings(MigrateDbSettings, ResultsDbSettings):
    """Rollen der Ergebnis-DB (``db/results/bootstrap.sql``, ADR 0013)."""

    model_config = SettingsConfigDict(
        env_prefix="RESULTS_DB_", env_file=".env", extra="ignore"
    )

    evaluator_password: Password
    grafana_ro_password: Password

    def role_passwords(self) -> dict[str, SecretStr]:
        return {
            "migrator": self.migrator_password,
            "evaluator": self.evaluator_password,
            "grafana_ro": self.grafana_ro_password,
        }


def bootstrap(
    network: NetworkSettings, settings: MigrateDbSettings, db_dir: Path
) -> None:
    """Extension, Rollen und DB-Owner anlegen, danach Passwörter setzen."""
    script = (db_dir / "bootstrap.sql").read_bytes()
    with connect(network, settings, autocommit=True) as conn:
        conn.execute(script)
        for role, password in settings.role_passwords().items():
            conn.execute(
                sql.SQL("ALTER ROLE {} PASSWORD {}").format(
                    sql.Identifier(role), sql.Literal(password.get_secret_value())
                )
            )
    log.info("Bootstrap ausgeführt", extra={"roles": len(settings.role_passwords())})


def migration_files(migrations_dir: Path) -> list[Path]:
    return sorted(p for p in migrations_dir.iterdir() if MIGRATION_FILE.match(p.name))


def apply_migrations(
    network: NetworkSettings, settings: MigrateDbSettings, db_dir: Path
) -> int:
    """Fehlende Migrationen anwenden; gibt die Anzahl der angewendeten Dateien zurück."""
    files = migration_files(db_dir / "migrations")
    with connect(
        network,
        settings,
        user="migrator",
        password=settings.migrator_password,
        autocommit=True,
    ) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (LOCK_ID,))
        conn.execute(CREATE_SCHEMA_MIGRATIONS)
        applied: dict[str, str] = dict(
            conn.execute("SELECT filename, sha256 FROM schema_migrations").fetchall()
        )

        missing = sorted(set(applied) - {p.name for p in files})
        if missing:
            msg = f"In der Datenbank angewendet, aber nicht mehr vorhanden: {', '.join(missing)}"
            raise MigrationError(msg)

        count = 0
        for path in files:
            content = path.read_bytes()
            digest = hashlib.sha256(content).hexdigest()

            if path.name in applied:
                if applied[path.name] != digest:
                    msg = (
                        f"{path.name} wurde nach dem Anwenden geändert. "
                        "Angewendete Migrationen nie ändern, stattdessen eine neue Datei anlegen."
                    )
                    raise MigrationError(msg)
                log.info("Migration übersprungen", extra={"file": path.name})
                continue

            start = time.perf_counter()
            with conn.transaction():
                conn.execute(content)
                conn.execute(
                    "INSERT INTO schema_migrations (filename, sha256) VALUES (%s, %s)",
                    (path.name, digest),
                )
            log.info(
                "Migration angewendet",
                extra={
                    "file": path.name,
                    "duration_s": round(time.perf_counter() - start, 2),
                },
            )
            count += 1

    return count


def run(target: Target, base_dir: Path) -> int:
    network = load(NetworkSettings)
    settings_cls = {
        Target.RAW: MigrateRawDbSettings,
        Target.RESULTS: MigrateResultsDbSettings,
    }
    settings = load(settings_cls[target])
    db_dir = base_dir / target.value
    bootstrap(network, settings, db_dir)
    return apply_migrations(network, settings, db_dir)
