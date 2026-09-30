"""Aufruf: ``python -m pipeline.migrate raw`` (bzw. ``results``)."""

import logging
from pathlib import Path
from typing import Annotated

import psycopg
import typer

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
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        count = run(target, migrations_dir)
    except (MigrationError, psycopg.Error) as exc:
        log.exception("Abbruch")
        raise typer.Exit(code=1) from exc
    log.info("fertig, %d Migration(en) angewendet", count)


if __name__ == "__main__":
    app()
