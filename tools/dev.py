"""Befehle für Entwicklung und Betrieb, gleich unter macOS, Linux und Windows.

Aufruf aus dem Repo: ``uv run tools/dev.py <befehl>``, Übersicht mit ``--help``.
Die Befehle rufen ``docker compose`` bzw. die Prüfwerkzeuge auf und geben jeden Aufruf
vorher aus.
"""

import os
import subprocess
import sys
from pathlib import Path
from typing import Annotated

import typer

from pipeline.common.mqtt_auth import (
    SERVICE_USERS,
    MqttUsersError,
    hash_password_file,
    users_from_env,
)
from pipeline.common.version import git_commit

ROOT = Path(__file__).resolve().parent.parent
# `name:` in compose.yaml; Präfix der Volumes.
PROJECT = "thesis-datenpipeline"
# Spec-Repo (öffentlich), Quelle von datenspec im Image und in .venv.
DATENSPEC = Path("external") / "Thesis-Datenspec"
# Gehashte Passwörter des Brokers; Compose bindet data/mqtt/ in den Broker ein.
MQTT_PASSWD = ROOT / "data" / "mqtt" / "passwd"
# Die Pipeline-Dienste liegen im Compose-Profil pipeline; jeder Aufruf, der den ganzen
# Stack meint, nennt es, damit up und down dieselben Container sehen.
PIPELINE_PROFILE = ("--profile", "pipeline")
# Dienste ohne Profil, für `up --infra`.
INFRA_SERVICES = ("mosquitto", "chrony", "db-raw", "db-results", "grafana", "prometheus")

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


def ensure_datenspec() -> None:
    """Submodul des Spec-Repos auschecken, falls es fehlt; warnen, wenn es nicht auf dem
    im Repo festgehaltenen Commit steht (dann baut das Image diesen anderen Stand)."""
    if not (ROOT / DATENSPEC / "pyproject.toml").exists():
        run("git", "submodule", "update", "--init", DATENSPEC.as_posix())
        return
    status = subprocess.run(
        ["git", "submodule", "status", DATENSPEC.as_posix()],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    ).stdout
    if status.startswith("+"):
        typer.echo(
            f"Warnung: {DATENSPEC.as_posix()} steht auf {status.split()[0].lstrip('+')[:7]} "
            "statt auf dem festgehaltenen Commit; zurücksetzen mit "
            f"git submodule update {DATENSPEC.as_posix()}",
            err=True,
        )


@app.command()
def build() -> None:
    """Image bauen; holt vorher das Submodul external/Thesis-Datenspec (datenspec)."""
    ensure_datenspec()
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


def env_values() -> dict[str, str]:
    """Werte aus .env, überschrieben von der Umgebung (wie bei Compose)."""
    values: dict[str, str] = {}
    env_file = ROOT / ".env"
    if env_file.exists():
        for raw in env_file.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            values[key.strip()] = value.strip().strip("\"'")
    return values | dict(os.environ)


def write_mqtt_passwd() -> bool:
    """data/mqtt/passwd aus .env erzeugen; False bei MQTT_AUTH=off (nicht nötig)."""
    env = env_values()
    if env.get("MQTT_AUTH", "on") == "off":
        typer.echo("MQTT_AUTH=off: Broker ohne Anmeldung, keine Passwortdatei.", err=True)
        return False
    try:
        users = users_from_env(env)
        content = hash_password_file(users)
    except MqttUsersError as exc:
        typer.echo(f"MQTT-Benutzer: {exc}", err=True)
        raise typer.Exit(1) from exc
    MQTT_PASSWD.parent.mkdir(parents=True, exist_ok=True)
    tmp = MQTT_PASSWD.with_suffix(".tmp")
    tmp.write_text(content, encoding="utf-8")
    tmp.chmod(0o600)
    tmp.replace(MQTT_PASSWD)
    picos = sum(1 for user in users if user not in SERVICE_USERS)
    typer.echo(
        f"{MQTT_PASSWD.relative_to(ROOT)}: {len(users)} Benutzer, davon {picos} Picos",
        err=True,
    )
    return True


@app.command()
def up(
    infra: Annotated[
        bool,
        typer.Option("--infra", help="nur die Infrastruktur, ohne die Pipeline-Dienste"),
    ] = False,
) -> None:
    """Stack starten und warten, bis alle Dienste bereit sind.

    Startet Datenbanken, Broker, Zeitserver, Grafana, Prometheus und die Pipeline-Dienste
    (Profil pipeline, mit Migration). Mit --infra nur die Infrastruktur, z. B. um einen
    Dienst aus der Entwicklungsumgebung dagegen laufen zu lassen. Erzeugt vorher die
    Passwortdatei des Brokers aus .env (außer bei MQTT_AUTH=off).
    """
    write_mqtt_passwd()
    if infra:
        compose("up", "-d", "--wait", *INFRA_SERVICES)
        return
    # Fehlt das Image, baut Compose es hier; dann soll der Git-Stand stimmen wie bei build.
    compose(
        *PIPELINE_PROFILE,
        "up",
        "-d",
        "--wait",
        "--remove-orphans",
        env={**os.environ, "GIT_COMMIT": git_commit()},
    )


@app.command("mqtt-users")
def mqtt_users() -> None:
    """Benutzer des Brokers aus .env übernehmen (MQTT_*_PASSWORD, MQTT_PICO_<ID>).

    Schreibt data/mqtt/passwd und startet den Broker neu, falls er läuft. Nötig nach
    jedem neuen Pico oder geänderten Passwort.
    """
    if not write_mqtt_passwd():
        return
    running = subprocess.run(
        ["docker", "compose", "ps", "-q", "mosquitto"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()
    if running:
        compose("restart", "mosquitto")


@app.command()
def migrate() -> None:
    """Migrationen der Rohdaten-DB im Container anwenden."""
    compose("--profile", "pipeline", "run", "--rm", "migrate")


@app.command()
def down() -> None:
    """Alle Container stoppen und entfernen; Volumes (Daten) bleiben.

    Immer mit dem Profil pipeline: Ein ``docker compose down`` ohne Profil entfernt das
    Netz unter den laufenden Pipeline-Containern, die danach nicht mehr starten
    („network not found“).
    """
    compose(*PIPELINE_PROFILE, "down")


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
    # Nicht `down -v db-raw`: down ohne Profil kann das Netz entfernen, und die
    # gestoppten Pipeline-Container starten danach nicht mehr („network not found“).
    compose("rm", "--stop", "--force", "db-raw")
    run("docker", "volume", "rm", f"{PROJECT}_db-raw-data")
    compose("up", "-d", "--wait", "db-raw")
    migrate()


@app.command("rebuild-raw")
def rebuild_raw(
    yes: Annotated[bool, typer.Option("--yes", help="ohne Rückfrage")] = False,
) -> None:
    """Projektionen der Rohdaten-DB leeren und vom processor neu aufbauen lassen.

    Stoppt den processor, leert als migrator alle Tabellen, die er schreibt (raw_messages
    bleibt), und startet ihn wieder (docs/plan-processor.md, 9).
    """
    if not yes:
        typer.confirm(
            "Leert alle Tabellen des processor (Datentabellen, runs, boots, raw_processing, "
            "clock_corrections …) und baut sie aus raw_messages neu auf. Fortfahren?",
            abort=True,
        )
    compose("--profile", "pipeline", "stop", "processor")
    compose(
        "--profile",
        "pipeline",
        "run",
        "--rm",
        "migrate",
        "python",
        "-m",
        "pipeline.migrate.rebuild",
    )
    compose("--profile", "pipeline", "up", "-d", "processor")
    typer.echo(
        "Neuaufbau läuft: Bis der processor fertig ist (Log „Neuaufbau verarbeitet“), "
        "zeigt Grafana keine neuen Daten; die Verzugs-Alarme schweigen so lange.",
        err=True,
    )


@app.command("sd-import")
def sd_import(
    paths: Annotated[
        list[Path],
        typer.Argument(exists=True, resolve_path=True, help="Dateien oder Ordner"),
    ],
) -> None:
    """SD-Dateien oder Ordner importieren (docs/adr/0012-sd-importer.md, A2).

    Bindet jeden Pfad nur lesend unter /import/<n> in den Container ein und startet dort
    den Importer (Rolle ingestor, Archiv data/archive). Eine Zeile je Datei (landed,
    known, failed, error); Exit 1, wenn eine Datei nicht landed oder known ist. Setzt
    eine laufende Rohdaten-DB voraus (`up`).
    """
    running = subprocess.run(
        ["docker", "compose", "ps", "-q", "db-raw"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()
    if not running:
        typer.echo("db-raw läuft nicht; vorher `uv run tools/dev.py up`.", err=True)
        raise typer.Exit(1)
    mounts: list[str] = []
    targets: list[str] = []
    for n, path in enumerate(paths):
        host = path if path.is_dir() else path.parent
        mounts += ["-v", f"{host}:/import/{n}:ro"]
        targets.append(f"/import/{n}" if path.is_dir() else f"/import/{n}/{path.name}")
    compose(
        *PIPELINE_PROFILE,
        "run",
        "--rm",
        "--no-deps",
        *mounts,
        "sd-importer",
        "python",
        "-m",
        "pipeline.sd_import",
        "import",
        *targets,
    )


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
