"""Aufruf: ``python -m pipeline.sd_import [serve]`` (Dienst ``sd-importer`` in
``compose.yaml``) oder ``python -m pipeline.sd_import import <pfad>…`` (CLI, im Container
über ``uv run tools/dev.py sd-import``)."""

import logging
import sys
from pathlib import Path
from typing import Annotated

import psycopg
import typer

from pipeline.common.config import ConfigError, load
from pipeline.common.config.db import RawDbSettings, Target
from pipeline.common.config.network import NetworkSettings
from pipeline.common.config.pipeline import (
    DB_CONNECT_OPTIONS,
    SD_ARCHIVE_DIR,
    SD_INBOX_DIR,
    SD_POLL_S,
    SD_STABLE_S,
)
from pipeline.common.db import DbOutage, connect
from pipeline.common.lifecycle import install_stop_handlers
from pipeline.common.log import setup_logging
from pipeline.common.metrics import start_metrics_server
from pipeline.common.version import pipeline_version
from pipeline.sd_import.cli import CliImporter, MissingPath, collect
from pipeline.sd_import.inbox import Inbox
from pipeline.sd_import.service import ImportService

log = logging.getLogger("pipeline.sd_import")

app = typer.Typer(
    add_completion=False,
    help="SD-Importer: Dateien von der SD-Karte in die Rohdaten-DB (ADR 0012).",
)

Archive = Annotated[Path, typer.Option(help="Archiv der Originaldateien")]


@app.callback(invoke_without_command=True)
def main(ctx: typer.Context) -> None:
    """Ohne Unterbefehl läuft der Dienst (``serve``)."""
    if ctx.invoked_subcommand is None:
        serve()


def _settings() -> tuple[NetworkSettings, RawDbSettings]:
    try:
        return load(NetworkSettings), load(RawDbSettings)
    except ConfigError:
        log.critical("Ungültige Konfiguration", exc_info=True)
        raise typer.Exit(code=1) from None


def _connector(network: NetworkSettings, db: RawDbSettings, name: str):
    def connect_db() -> psycopg.Connection:
        return connect(
            network, db, autocommit=True, application_name=name, **DB_CONNECT_OPTIONS
        )

    return connect_db


@app.command()
def serve(
    inbox: Annotated[Path, typer.Option(help="Überwachter Ordner")] = Path(SD_INBOX_DIR),
    archive: Archive = Path(SD_ARCHIVE_DIR),
    events: Annotated[
        bool, typer.Option(help="watchdog-Ereignisse zusätzlich zum Scan")
    ] = True,
    stable_s: Annotated[
        float, typer.Option(help="Stillstand, bis eine Datei als fertig gilt")
    ] = SD_STABLE_S,
    poll_s: Annotated[float, typer.Option(help="Abstand der Scans")] = SD_POLL_S,
) -> None:
    """Dienst: Inbox überwachen und neue Dateien importieren."""
    setup_logging()
    network, db = _settings()
    log.info(
        "Dienst gestartet",
        extra={
            "version": pipeline_version(),
            "raw_db": f"{network.raw_db_host}:{network.raw_db_port}/{db.name}",
            "db_user": db.user,
            "metrics_port": network.metrics_port,
            "inbox": str(inbox),
            "archive": str(archive),
            "events": events,
            "stable_s": stable_s,
            "poll_s": poll_s,
        },
    )
    stop = install_stop_handlers()
    start_metrics_server(network.metrics_port)
    service = ImportService(
        _connector(network, db, "sd_importer"),
        Inbox(inbox),
        archive_root=archive,
        stop=stop,
        outage=DbOutage(log, Target.RAW),
        events=events,
        stable_s=stable_s,
        poll_s=poll_s,
    )
    raise typer.Exit(code=service.run())


@app.command("import")
def import_cmd(
    paths: Annotated[list[Path], typer.Argument(help="Dateien oder Ordner (rekursiv)")],
    archive: Archive = Path(SD_ARCHIVE_DIR),
) -> None:
    """Dateien oder Ordner direkt importieren; eine Zeile je Datei auf stdout.

    Exit 0, wenn jede Datei landed oder known ist, sonst 1.
    """
    setup_logging(sys.stderr)
    network, db = _settings()
    try:
        files = collect(paths)
    except MissingPath as exc:
        typer.echo(f"Pfad nicht gefunden: {exc}", err=True)
        raise typer.Exit(code=1) from None
    log.info(
        "Import gestartet",
        extra={
            "version": pipeline_version(),
            "raw_db": f"{network.raw_db_host}:{network.raw_db_port}/{db.name}",
            "db_user": db.user,
            "archive": str(archive),
            "files": len(files),
        },
    )
    importer = CliImporter(
        _connector(network, db, "sd_import_cli"),
        archive_root=archive,
        out=sys.stdout,
        outage=DbOutage(log, Target.RAW),
    )
    try:
        code = importer.run(files)
    except KeyboardInterrupt:
        importer.close()
        log.info("Abgebrochen (Strg+C)")
        raise typer.Exit(code=130) from None
    raise typer.Exit(code=code)


if __name__ == "__main__":
    app()
