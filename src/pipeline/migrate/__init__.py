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
from enum import StrEnum
from pathlib import Path

import psycopg
from psycopg import sql
from pydantic import SecretStr, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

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


class Target(StrEnum):
    RAW = "raw"
    RESULTS = "results"


class MigrationError(Exception):
    """Abbruch: Einstellungen fehlen oder Dateien und Datenbank passen nicht zusammen."""


class DbSettings(BaseSettings):
    """Verbindung und Rollen-Passwörter einer Datenbank.

    ``user``/``password`` sind der Superuser des Containers (POSTGRES_USER), nur für den
    Bootstrap.
    """

    host: str = "localhost"
    port: int = 5432
    name: str
    user: str
    password: SecretStr
    migrator_password: SecretStr

    def role_passwords(self) -> dict[str, SecretStr]:
        return {"migrator": self.migrator_password}


class RawDbSettings(DbSettings):
    model_config = SettingsConfigDict(
        env_prefix="RAW_DB_", env_file=".env", extra="ignore"
    )

    ingestor_password: SecretStr
    processor_password: SecretStr
    evaluator_password: SecretStr
    grafana_ro_password: SecretStr

    def role_passwords(self) -> dict[str, SecretStr]:
        return {
            "migrator": self.migrator_password,
            "ingestor": self.ingestor_password,
            "processor": self.processor_password,
            "evaluator": self.evaluator_password,
            "grafana_ro": self.grafana_ro_password,
        }


class ResultsDbSettings(DbSettings):
    # Rollen der Ergebnis-DB folgen mit ihrem Entwurf.
    model_config = SettingsConfigDict(
        env_prefix="RESULTS_DB_", env_file=".env", extra="ignore"
    )


def load_settings(target: Target) -> DbSettings:
    settings_cls = {Target.RAW: RawDbSettings, Target.RESULTS: ResultsDbSettings}[target]
    try:
        return settings_cls()
    except ValidationError as exc:
        # Nur die Namen nennen: pydantic gibt sonst die eingelesenen Werte aus .env
        # mit aus, darunter Passwörter.
        prefix = settings_cls.model_config.get("env_prefix", "")
        names = ", ".join(
            f"{prefix}{err['loc'][0]}".upper() for err in exc.errors(include_input=False)
        )
        msg = f"Fehlende oder ungültige Einstellungen: {names}"
        raise MigrationError(msg) from None


def connect(settings: DbSettings, user: str, password: SecretStr) -> psycopg.Connection:
    return psycopg.connect(
        host=settings.host,
        port=settings.port,
        dbname=settings.name,
        user=user,
        password=password.get_secret_value(),
        autocommit=True,
    )


def bootstrap(settings: DbSettings, db_dir: Path) -> None:
    """Extension, Rollen und DB-Owner anlegen, danach Passwörter setzen."""
    script = (db_dir / "bootstrap.sql").read_bytes()
    with connect(settings, settings.user, settings.password) as conn:
        conn.execute(script)
        for role, password in settings.role_passwords().items():
            conn.execute(
                sql.SQL("ALTER ROLE {} PASSWORD {}").format(
                    sql.Identifier(role), sql.Literal(password.get_secret_value())
                )
            )
    log.info(
        "Bootstrap ausgeführt, Passwörter für %d Rollen gesetzt",
        len(settings.role_passwords()),
    )


def migration_files(migrations_dir: Path) -> list[Path]:
    return sorted(p for p in migrations_dir.iterdir() if MIGRATION_FILE.match(p.name))


def apply_migrations(settings: DbSettings, db_dir: Path) -> int:
    """Fehlende Migrationen anwenden; gibt die Anzahl der angewendeten Dateien zurück."""
    files = migration_files(db_dir / "migrations")
    with connect(settings, "migrator", settings.migrator_password) as conn:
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
                log.info("übersprungen  %s", path.name)
                continue

            start = time.perf_counter()
            with conn.transaction():
                conn.execute(content)
                conn.execute(
                    "INSERT INTO schema_migrations (filename, sha256) VALUES (%s, %s)",
                    (path.name, digest),
                )
            log.info("angewendet    %s (%.2f s)", path.name, time.perf_counter() - start)
            count += 1

    return count


def run(target: Target, base_dir: Path) -> int:
    settings = load_settings(target)
    db_dir = base_dir / target.value
    bootstrap(settings, db_dir)
    return apply_migrations(settings, db_dir)
