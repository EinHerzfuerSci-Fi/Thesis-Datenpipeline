"""Aufruf: ``python -m pipeline.migrate raw`` (bzw. ``results``)."""

import logging
from pathlib import Path
from typing import Annotated

import psycopg
import typer

from pipeline.common.config import ConfigError
from pipeline.common.log import setup_logging
from pipeline.common.version import pipeline_version
from pipeline.migrate import MigrationError, Target, run

log = logging.getLogger("pipeline.migrate")

app = typer.Typer(add_completion=False)


@app.command()
def main(
    target: Target,
    migrations_dir: Annotated[
        Path,
        typer.Option(envvar="MIGRATIONS_DIR", help="Ordner mit raw/ und results/"),
    ] = Path("db"),
) -> None:
    """Bootstrap und Migrationen für eine Datenbank ausführen."""
    setup_logging()
    log.info(
        "Dienst gestartet",
        extra={
            "version": pipeline_version(),
            "target": target.value,
            "migrations_dir": str(migrations_dir),
        },
    )
    try:
        count = run(target, migrations_dir)
    except (ConfigError, MigrationError, psycopg.Error) as exc:
        log.critical("Abbruch", exc_info=True)
        raise typer.Exit(code=1) from exc
    log.info("Migrationen fertig", extra={"applied": count})


if __name__ == "__main__":
    app()
