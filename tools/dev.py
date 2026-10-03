"""Befehle für Entwicklung und Betrieb, gleich unter macOS, Linux und Windows.

Aufruf aus dem Repo: ``uv run tools/dev.py <befehl>``, Übersicht mit ``--help``.
Die Befehle rufen ``docker compose`` bzw. die Prüfwerkzeuge auf und geben jeden Aufruf
vorher aus; Geheimnisse (``GITHUB_TOKEN``) gehen nur über die Umgebung an Docker.
"""

import os
import subprocess
import sys
from pathlib import Path
from typing import Annotated

import typer

from pipeline.common.version import git_commit

ROOT = Path(__file__).resolve().parent.parent

app = typer.Typer(
    add_completion=False,
    no_args_is_help=True,
    help="Befehle für Entwicklung und Betrieb der Pipeline.",
)


def run(*args: str, env: dict[str, str] | None = None) -> None:
    """Befehl im Repo-Ordner ausführen; bricht bei einem Fehler mit dessen Exit-Code ab."""
    typer.echo("> " + " ".join(args), err=True)
    result = subprocess.run(args, cwd=ROOT, env=env, check=False)
    if result.returncode != 0:
        raise typer.Exit(result.returncode)


def compose(*args: str, env: dict[str, str] | None = None) -> None:
    run("docker", "compose", *args, env=env)


def python_module(*args: str) -> None:
    run(sys.executable, "-m", *args)


@app.command()
def build() -> None:
    """Image bauen; braucht GITHUB_TOKEN (Lesezugriff auf das Repo von datenspec)."""
    if not os.environ.get("GITHUB_TOKEN"):
        typer.echo(
            "GITHUB_TOKEN fehlt: Token mit Lesezugriff auf "
            "EinHerzfuerSci-Fi/Thesis-Datenspec setzen, z. B.\n"
            "  PowerShell 7: $env:GITHUB_TOKEN = Read-Host -MaskInput\n"
            "  zsh/bash:     read -rs GITHUB_TOKEN && export GITHUB_TOKEN",
            err=True,
        )
        raise typer.Exit(1)
    commit = git_commit()
    typer.echo(f"Git-Stand im Image: {commit}", err=True)
    # Alle Pipeline-Dienste nutzen dasselbe Image; es entsteht über migrate.
    compose(
        "--profile",
        "pipeline",
        "build",
        "migrate",
        env={**os.environ, "GIT_COMMIT": commit},
    )


@app.command()
def up() -> None:
    """Infrastruktur starten: Datenbanken, Broker, Grafana, Prometheus."""
    compose("up", "-d", "--wait")


@app.command()
def migrate() -> None:
    """Migrationen der Rohdaten-DB im Container anwenden."""
    compose("--profile", "pipeline", "run", "--rm", "migrate")


@app.command()
def down() -> None:
    """Alle Container stoppen und entfernen; Volumes (Daten) bleiben."""
    compose("--profile", "pipeline", "down")


@app.command("reset-raw-db")
def reset_raw_db(
    yes: Annotated[bool, typer.Option("--yes", help="ohne Rückfrage")] = False,
) -> None:
    """Rohdaten-DB samt Volume löschen, neu starten und migrieren. LÖSCHT ALLE ROHDATEN."""
    if not yes:
        typer.confirm(
            "Löscht db-raw mit allen Daten (raw_messages, Datentabellen, …). Fortfahren?",
            abort=True,
        )
    compose("down", "-v", "db-raw")
    compose("up", "-d", "--wait", "db-raw")
    migrate()


@app.command()
def check() -> None:
    """Lint, Format, Typen und Unit-Tests prüfen."""
    python_module("ruff", "check", ".")
    python_module("ruff", "format", "--check", ".")
    python_module("ty", "check")
    python_module("pytest", "-q")


@app.command()
def backup() -> None:
    """Noch nicht umgesetzt: Datenbanken und Datei-Archiv sichern."""
    not_implemented("backup")


@app.command()
def restore() -> None:
    """Noch nicht umgesetzt: Sicherung zurückspielen."""
    not_implemented("restore")


def not_implemented(name: str) -> None:
    typer.echo(
        f"{name}: noch nicht umgesetzt (Platzhalter als Gedankenstütze).", err=True
    )
    raise typer.Exit(1)


if __name__ == "__main__":
    app()
