"""Befehle für Entwicklung und Betrieb, gleich unter macOS, Linux und Windows.

Aufruf aus dem Repo: ``uv run tools/dev.py <befehl>``, Übersicht mit ``--help``.
Die Befehle rufen ``docker compose`` bzw. die Prüfwerkzeuge auf und geben jeden Aufruf
vorher aus.
"""

import json
import os
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Annotated

import typer

from pipeline.common.dumps import (
    compare_counts,
    dump_name,
    latest_dump,
    prune_dumps,
    prune_stale_tmp,
    snapshot_mismatches,
    tmp_path,
)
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
# Sicherung (docs/adr/0008-backup.md): Dump-Ordner außerhalb der Arbeitskopie, damit
# `git clean` oder ein neues Klonen ihn nicht berührt.
DUMP_DIR = Path.home() / "Backups" / "thesis-datenpipeline" / "dumps"
DUMP_SERVICES = ("db-raw", "db-results")
# borgmatic-Konfiguration je Repo, nur auf dem Host (ADR 0008, K).
BORGMATIC_DIR = Path.home() / ".config" / "borgmatic" / "thesis"
# Stand der Rohdaten-DB im Repo, damit sich Auswertungen nachvollziehen lassen (README,
# „Snapshot der Rohdaten-DB“). Eine Datei, die jeder neue Snapshot überschreibt.
SNAPSHOT_DIR = ROOT / "db" / "raw" / "snapshot"
SNAPSHOT_DUMP = SNAPSHOT_DIR / "db-raw.dump"
SNAPSHOT_INFO = SNAPSHOT_DIR / "snapshot.json"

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
    """Migrationen der Rohdaten- und der Ergebnis-DB im Container anwenden."""
    compose("--profile", "pipeline", "run", "--rm", "migrate")
    compose("--profile", "pipeline", "run", "--rm", "migrate-results")


@app.command()
def evaluate() -> None:
    """Einen Durchlauf des evaluator sofort ausführen (Abgleich MQTT ↔ SD, ADR 0013).

    Läuft im Container wie der Dienst, mit dessen Rollen; der Dienst selbst wartet
    weiter auf seinen nächsten Durchlauf.
    """
    compose(
        *PIPELINE_PROFILE,
        "run",
        "--rm",
        "evaluator",
        "python",
        "-m",
        "pipeline.evaluation",
        "once",
    )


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
    from_snapshot: Annotated[
        bool,
        typer.Option(
            "--from-snapshot",
            help="vor der Migration den Snapshot aus db/raw/snapshot/ einspielen",
        ),
    ] = False,
) -> None:
    """Rohdaten-DB samt Volume löschen, neu starten und migrieren. LÖSCHT ALLE ROHDATEN.

    Mit --from-snapshot danach den Snapshot im Repo einspielen und gegen dessen
    snapshot.json prüfen; neuere Migrationen wendet ``migrate`` anschließend an.
    """
    if from_snapshot and not SNAPSHOT_DUMP.exists():
        typer.echo(f"Kein Snapshot: {SNAPSHOT_DUMP.relative_to(ROOT)} fehlt.", err=True)
        raise typer.Exit(1)
    if not yes:
        then = (
            f"und spielt danach {SNAPSHOT_DUMP.relative_to(ROOT).as_posix()} ein"
            if from_snapshot
            else "und legt sie leer neu an"
        )
        typer.confirm(
            f"Löscht db-raw mit allen Daten (raw_messages, Datentabellen, …) {then}. "
            "Fortfahren?",
            abort=True,
        )
    # Nicht `down -v db-raw`: down ohne Profil kann das Netz entfernen, und die
    # gestoppten Pipeline-Container starten danach nicht mehr („network not found“).
    compose("rm", "--stop", "--force", "db-raw")
    volume = f"{PROJECT}_db-raw-data"
    # Nach einem frischen Klonen gibt es das Volume noch nicht.
    exists = subprocess.run(
        ["docker", "volume", "inspect", volume], capture_output=True, check=False
    )
    if exists.returncode == 0:
        run("docker", "volume", "rm", volume)
    compose("up", "-d", "--wait", "db-raw")
    if from_snapshot:
        load_snapshot()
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


class DumpError(Exception):
    """Ein Dump ist fehlgeschlagen oder leer."""


def dump_service(service: str, folder: Path, at: datetime) -> Path:
    """``pg_dump`` eines DB-Dienstes in den Ordner, erst als Zwischendatei, dann umbenannt.

    Läuft im Container: Der Client passt zur Server-Version, Benutzer und DB kommen aus
    dessen ``POSTGRES_USER``/``POSTGRES_DB``. Unkomprimiert, damit Borg dedupliziert.
    """
    final = folder / dump_name(service, at)
    tmp = tmp_path(final, os.getpid())
    command = (
        "docker", "compose", "exec", "-T", service, "sh", "-c",
        'pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc --compress=0',
    )  # fmt: skip
    typer.echo("> " + " ".join(command[:-1]) + f" '{command[-1]}' > {final}", err=True)
    try:
        with tmp.open("wb") as out:
            result = subprocess.run(
                command, cwd=ROOT, stdout=out, stderr=subprocess.PIPE, check=False
            )
    except OSError as exc:
        tmp.unlink(missing_ok=True)
        msg = f"{service}: {exc}"
        raise DumpError(msg) from exc
    stderr = result.stderr.decode(errors="replace").strip()
    if result.returncode != 0 or tmp.stat().st_size == 0:
        tmp.unlink(missing_ok=True)
        msg = f"{service}: Exit {result.returncode}: {stderr or 'leerer Dump'}"
        raise DumpError(msg)
    if stderr:
        typer.echo(stderr, err=True)
    tmp.replace(final)
    return final


def notify(message: str) -> None:
    """macOS-Mitteilung; anderswo nur die Ausgabe auf stderr."""
    if sys.platform != "darwin":
        return
    # Text als Argument statt im Skript: Anführungszeichen in der Meldung sind harmlos.
    script = (
        "on run argv",
        'display notification (item 1 of argv) with title "Thesis-Backup"',
        "end run",
    )
    args = [arg for line in script for arg in ("-e", line)]
    subprocess.run(["/usr/bin/osascript", *args, message], check=False)


@app.command()
def backup(
    folder: Annotated[
        Path, typer.Option("--dir", help="Dump-Ordner (außerhalb der Arbeitskopie)")
    ] = DUMP_DIR,
    keep: Annotated[
        int, typer.Option(min=1, help="Dumps je DB, die liegen bleiben")
    ] = 48,
    hook: Annotated[
        bool,
        typer.Option(
            "--hook",
            help="Als borgmatic-Hook: immer Exit 0, Fehler als macOS-Mitteilung.",
        ),
    ] = False,
) -> None:
    """Beide Datenbanken mit pg_dump in den Dump-Ordner sichern (docs/adr/0008-backup.md, D).

    Behält je DB die neuesten ``--keep`` Dumps. Die Dateien sichert borgmatic (lokal,
    USB) danach mit dem übrigen Bestand; ohne ``--hook`` Exit 1, wenn ein Dump fehlschlägt.
    Setzt laufende DB-Container voraus (`up`).
    """
    folder = folder.expanduser()
    folder.mkdir(parents=True, exist_ok=True)
    now = datetime.now(UTC)
    failed: list[str] = []
    for service in DUMP_SERVICES:
        try:
            path = dump_service(service, folder, now)
        except DumpError as exc:
            failed.append(str(exc))
            typer.echo(f"Dump fehlgeschlagen: {exc}", err=True)
        else:
            typer.echo(f"{path.name}: {path.stat().st_size / 1e6:.1f} MB", err=True)
    removed = prune_dumps(folder, DUMP_SERVICES, keep)
    removed += prune_stale_tmp(folder, now, timedelta(days=1))
    if removed:
        typer.echo(f"{len(removed)} alte Dateien gelöscht", err=True)
    if failed:
        if hook:
            notify(
                f"Dump fehlgeschlagen ({len(failed)}/{len(DUMP_SERVICES)}): {failed[0]}"
            )
            return
        raise typer.Exit(1)


class Repo(StrEnum):
    local = "local"
    usb = "usb"
    hetzner = "hetzner"


# Zeilen je Tabelle aller eigenen Schemas, als "schema.tabelle|n"; ohne Erweiterungen.
COUNT_ROWS_SQL = """
select format('%s.%s|%s', n.nspname, c.relname,
  (xpath('/row/n/text()', query_to_xml(
     format('select count(*) as n from %I.%I', n.nspname, c.relname),
     false, true, '')))[1]::text)
from pg_class c join pg_namespace n on n.oid = c.relnamespace
where c.relkind in ('r', 'p') and not c.relispartition
  and n.nspname not in ('pg_catalog', 'information_schema', 'pg_toast')
  and n.nspname not like '\\_timescaledb%' and n.nspname not like 'timescaledb\\_%'
  and not exists (select 1 from pg_depend d
                  where d.objid = c.oid and d.deptype = 'e')
order by 1
"""
HYPERTABLES_SQL = (
    "select count(*) from pg_extension e, timescaledb_information.hypertables "
    "where e.extname = 'timescaledb'"
)
RESTORE_DB = "restore_test"
# Nur für den Wegwerf-Container ohne veröffentlichten Port.
RESTORE_PASSWORD = "restore-test-only"  # noqa: S105


def parse_counts(output: str) -> dict[str, int]:
    rows = (line.rpartition("|") for line in output.splitlines() if "|" in line)
    return {name: int(n) for name, _, n in rows}


def compose_image(service: str) -> str:
    """Image des Dienstes laut compose.yaml: gleiche Version wie live (ADR 0008, I)."""
    config = subprocess.run(
        ["docker", "compose", "config", "--format", "json"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return json.loads(config)["services"][service]["image"]


def live_query(service: str, sql: str) -> str | None:
    """Abfrage in der laufenden DB; ``None``, wenn der Dienst nicht läuft."""
    running = subprocess.run(
        ["docker", "compose", "ps", "-q", service],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()
    if not running:
        return None
    # SQL als Argument $1 der Shell, damit es nicht durch zwei Quoting-Ebenen muss.
    psql = 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -Atc "$1"'
    command = ("docker", "compose", "exec", "-T", service, "sh", "-c", psql, "sh", sql)
    return subprocess.run(
        command, cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout


class RestoreContainer:
    """Wegwerf-Container mit dem Image eines DB-Dienstes, ohne veröffentlichten Port."""

    def __init__(self, service: str) -> None:
        self.name = f"{PROJECT}-restore-test-{service}-{os.getpid()}"
        self.image = compose_image(service)

    def __enter__(self) -> RestoreContainer:
        run(
            "docker", "run", "-d", "--rm", "--name", self.name,
            "-e", f"POSTGRES_PASSWORD={RESTORE_PASSWORD}",
            "-e", "TIMESCALEDB_TELEMETRY=off",
            self.image,
        )  # fmt: skip
        self.wait()
        return self

    def __exit__(self, *_: object) -> None:
        subprocess.run(
            ["docker", "rm", "-f", self.name], capture_output=True, check=False
        )

    def exec(
        self, *args: str, stdin: Path | None = None
    ) -> subprocess.CompletedProcess[str]:
        # Über TCP statt Socket: Während der Initialisierung lauscht Postgres nur am Socket,
        # erst der endgültige Server nimmt TCP an (siehe wait).
        command = [
            "docker", "exec", "-i", "-e", f"PGPASSWORD={RESTORE_PASSWORD}", self.name,
            *args, "-h", "127.0.0.1", "-U", "postgres",
        ]  # fmt: skip
        if stdin is None:
            return subprocess.run(command, capture_output=True, text=True, check=False)
        with stdin.open("rb") as source:
            result = subprocess.run(
                command, stdin=source, capture_output=True, check=False
            )
        return subprocess.CompletedProcess(
            result.args,
            result.returncode,
            result.stdout.decode(errors="replace"),
            result.stderr.decode(errors="replace"),
        )

    def sql(self, sql: str, db: str = RESTORE_DB) -> str:
        result = self.exec("psql", "-d", db, "-v", "ON_ERROR_STOP=1", "-Atc", sql)
        if result.returncode != 0:
            msg = f"{self.name}: {result.stderr.strip()}"
            raise DumpError(msg)
        return result.stdout

    def wait(self, timeout: float = 120) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.exec("psql", "-d", "postgres", "-Atc", "select 1").returncode == 0:
                return
            time.sleep(1)
        msg = f"{self.name}: nach {timeout:.0f} s nicht bereit"
        raise DumpError(msg)


def restore_into(box: RestoreContainer, dump: Path) -> tuple[bool, bool]:
    """Dump in die DB ``RESTORE_DB`` des Wegwerf-Containers einspielen.

    Gibt ``(ok, timescale)`` zurück: ob pg_restore ohne Fehler lief, und ob das Image
    TimescaleDB hat.
    """
    box.sql(f"create database {RESTORE_DB}", db="postgres")
    timescale = bool(
        box.sql("select 1 from pg_available_extensions where name = 'timescaledb'")
    )
    if timescale:
        # ADR 0008, I: vor pg_restore anhalten, danach wieder einschalten.
        box.sql("create extension if not exists timescaledb")
        box.sql("select timescaledb_pre_restore()")
    result = box.exec(
        "pg_restore", "-d", RESTORE_DB, "--no-owner", "--no-privileges", stdin=dump
    )
    if timescale:
        box.sql("select timescaledb_post_restore()")
    messages = result.stderr.strip()
    if result.returncode != 0 or "error" in messages:
        typer.echo(f"pg_restore: Exit {result.returncode}\n{messages}", err=True)
        return False, timescale
    if messages:
        typer.echo(messages, err=True)
    return True, timescale


def restore_dump(service: str, dump: Path) -> bool:
    """Dump in einen Wegwerf-Container einspielen und mit der live-DB vergleichen.

    Gibt ``True`` zurück, wenn kein harter Fehler auftrat (siehe ``TableCheck.problem``).
    """
    typer.echo(f"\n{service}: {dump.name} ({dump.stat().st_size / 1e6:.1f} MB)", err=True)
    with RestoreContainer(service) as box:
        ok, timescale = restore_into(box, dump)
        restored = parse_counts(box.sql(COUNT_ROWS_SQL))
        hypertables = int(box.sql(HYPERTABLES_SQL) or 0) if timescale else 0

    live_output = live_query(service, COUNT_ROWS_SQL)
    live = None if live_output is None else parse_counts(live_output)
    checks = compare_counts(restored, live)
    width = max((len(check.name) for check in checks), default=10)
    typer.echo(f"{'Tabelle':<{width}} {'Dump':>9} {'live':>9}", err=True)
    for check in checks:
        mark = (
            f"  <- {check.problem}" if check.problem else ("  *" if check.differs else "")
        )
        restored_cell, live_cell = (
            "-" if n is None else str(n) for n in (check.restored, check.live)
        )
        typer.echo(
            f"{check.name:<{width}} {restored_cell:>9} {live_cell:>9}{mark}", err=True
        )
    ok = ok and not any(check.problem for check in checks)
    if live is None:
        typer.echo(f"{service} läuft nicht: kein Vergleich mit live.", err=True)
    elif timescale:
        live_hypertables = int(live_query(service, HYPERTABLES_SQL) or 0)
        typer.echo(f"Hypertables: Dump {hypertables}, live {live_hypertables}", err=True)
        if hypertables < live_hypertables:
            ok = False
            typer.echo("<- Hypertables fehlen im Dump", err=True)
    return ok


def extract_dumps(repo: Repo, folder: Path, target: Path) -> Path:
    """Dump-Ordner aus dem neuesten Archiv eines Borg-Repos nach ``target`` holen."""
    config = BORGMATIC_DIR / f"{repo}.yaml"
    # Borg speichert Pfade ohne führenden "/"; alles bis auf den letzten Teil abstreifen.
    archived = folder.relative_to(folder.anchor)
    run(
        "/opt/homebrew/bin/borgmatic", "-c", str(config), "extract",
        "--archive", "latest",
        "--path", archived.as_posix(),
        "--destination", str(target),
        "--strip-components", str(len(archived.parts) - 1),
    )  # fmt: skip
    return target / folder.name


@app.command("restore-test")
def restore_test(
    repo: Annotated[
        Repo | None,
        typer.Option(
            help="Dumps aus dem neuesten Archiv dieses Borg-Repos statt dem Ordner"
        ),
    ] = None,
    folder: Annotated[Path, typer.Option("--dir", help="Dump-Ordner")] = DUMP_DIR,
) -> None:
    """Neueste Dumps in Wegwerf-Container einspielen und prüfen (docs/adr/0008-backup.md, I).

    Je DB ein Container mit dem Image aus compose.yaml, ohne veröffentlichten Port;
    danach Zeilen je Tabelle gegen die laufende DB. Exit 1 nur bei harten Fehlern:
    pg_restore meldet Fehler, eine Tabelle oder Hypertable fehlt, oder eine Tabelle ist
    im Dump leer, live aber gefüllt. Andere Abweichungen markiert ``*``: Seit dem Dump
    kamen Daten hinzu, oder ``rebuild-raw`` hat abgeleitete Tabellen neu gefüllt.
    """
    folder = folder.expanduser()
    with tempfile.TemporaryDirectory(prefix="restore-test-") as scratch:
        source = folder if repo is None else extract_dumps(repo, folder, Path(scratch))
        failed: list[str] = []
        for service in DUMP_SERVICES:
            dump = latest_dump(source, service)
            if dump is None:
                typer.echo(f"{service}: kein Dump in {source}", err=True)
                failed.append(service)
                continue
            try:
                if not restore_dump(service, dump):
                    failed.append(service)
            except DumpError as exc:
                typer.echo(f"{service}: {exc}", err=True)
                failed.append(service)
    if failed:
        typer.echo(
            f"\nWiederherstellungstest fehlgeschlagen: {', '.join(failed)}", err=True
        )
        raise typer.Exit(1)
    typer.echo("\nWiederherstellungstest bestanden.", err=True)


def raw_exec(
    shell: str, *args: str, stdin: Path | None = None
) -> subprocess.CompletedProcess[bytes]:
    """Befehl in db-raw als Superuser; ``shell`` sieht ``$POSTGRES_USER``/``$POSTGRES_DB``.

    Bricht mit Exit 1 ab, wenn der Befehl fehlschlägt, und gibt dessen Fehlertext aus.
    """
    command = (
        "docker",
        "compose",
        "exec",
        "-T",
        "db-raw",
        "sh",
        "-c",
        shell,
        "sh",
        *args,
    )
    if stdin is None:
        result = subprocess.run(
            command,
            cwd=ROOT,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=False,
        )
    else:
        with stdin.open("rb") as source:
            result = subprocess.run(
                command, cwd=ROOT, stdin=source, capture_output=True, check=False
            )
    if result.returncode != 0:
        typer.echo(result.stderr.decode(errors="replace").strip(), err=True)
        raise typer.Exit(1)
    return result


def raw_sql(sql: str) -> str:
    """Abfrage in db-raw als Superuser; Ausgabe unformatiert (``psql -At``)."""
    psql = 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -Atc "$1"'
    return raw_exec(psql, sql).stdout.decode()


def load_snapshot() -> None:
    """Snapshot aus dem Repo in die frisch angelegte, leere db-raw einspielen.

    Reihenfolge: Rollen aus bootstrap.sql (der Dump nennt sie als Eigentümer und in
    GRANTs, enthält sie aber nicht), dann pg_restore mit Eigentümern und Rechten
    zwischen ``timescaledb_pre_restore()`` und ``…post_restore()`` (ADR 0008, I), dann
    Zeilen je Tabelle gegen snapshot.json. Die Passwörter der Rollen setzt erst das
    folgende ``migrate``; bis dahin kann sich kein Dienst anmelden und schreiben.
    """
    info = json.loads(SNAPSHOT_INFO.read_text(encoding="utf-8"))
    typer.echo(
        f"Snapshot vom {info['created_at']} (Git {info['git_commit']}, "
        f"{SNAPSHOT_DUMP.stat().st_size / 1e6:.1f} MB) einspielen",
        err=True,
    )
    psql = 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -q'
    raw_exec(psql, stdin=ROOT / "db" / "raw" / "bootstrap.sql")
    raw_sql("select timescaledb_pre_restore()")
    restore = 'pg_restore -U "$POSTGRES_USER" -d "$POSTGRES_DB" --exit-on-error'
    typer.echo(f"> docker compose exec -T db-raw {restore} < {SNAPSHOT_DUMP}", err=True)
    try:
        result = raw_exec(restore, stdin=SNAPSHOT_DUMP)
    finally:
        raw_sql("select timescaledb_post_restore()")
    if messages := result.stderr.decode(errors="replace").strip():
        typer.echo(messages, err=True)

    restored = parse_counts(raw_sql(COUNT_ROWS_SQL))
    problems = snapshot_mismatches(info["tables"], restored)
    hypertables = int(raw_sql(HYPERTABLES_SQL) or 0)
    if hypertables != info["hypertables"]:
        problems.append(f"Hypertables: Snapshot {info['hypertables']}, {hypertables}")
    if problems:
        typer.echo("Eingespielte DB weicht vom Snapshot ab:", err=True)
        for problem in problems:
            typer.echo(f"  {problem}", err=True)
        raise typer.Exit(1)
    typer.echo(
        f"Snapshot eingespielt: {len(restored)} Tabellen, "
        f"{sum(restored.values())} Zeilen, {hypertables} Hypertables wie in "
        f"{SNAPSHOT_INFO.name}",
        err=True,
    )


@app.command("snapshot-raw")
def snapshot_raw() -> None:
    """Aktuellen Stand der Rohdaten-DB als Snapshot ins Repo schreiben (db/raw/snapshot/).

    ``pg_dump -Fc`` der laufenden DB nach db-raw.dump, ersetzt den bisherigen Snapshot
    (ältere Stände stehen in der Git-Historie). Der Dump wird zur Probe in einen
    Wegwerf-Container eingespielt; was dort ankommt (Zeilen je Tabelle, Hypertables,
    letzte Migration) steht mit Zeitpunkt, Git-Stand und Versionen in snapshot.json.
    Danach beide Dateien committen. Setzt eine laufende Rohdaten-DB voraus (`up`).
    """
    if live_query("db-raw", "select 1") is None:
        typer.echo("db-raw läuft nicht; vorher `uv run tools/dev.py up`.", err=True)
        raise typer.Exit(1)
    SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
    tmp = tmp_path(SNAPSHOT_DUMP, os.getpid())
    # Komprimiert (Standard von -Fc): Im Repo zählt die Größe, nicht Borgs Deduplizierung.
    dump = 'pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc'
    typer.echo(f"> docker compose exec -T db-raw {dump} > {SNAPSHOT_DUMP}", err=True)
    created_at = datetime.now(UTC)
    with tmp.open("wb") as out:
        result = subprocess.run(
            ("docker", "compose", "exec", "-T", "db-raw", "sh", "-c", dump),
            cwd=ROOT,
            stdout=out,
            stderr=subprocess.PIPE,
            check=False,
        )
    stderr = result.stderr.decode(errors="replace").strip()
    if result.returncode != 0 or tmp.stat().st_size == 0:
        tmp.unlink(missing_ok=True)
        typer.echo(f"pg_dump: Exit {result.returncode}: {stderr or 'leer'}", err=True)
        raise typer.Exit(1)
    if stderr:
        typer.echo(stderr, err=True)

    # Zahlen aus der Probe statt aus der live-DB: Dort schreiben Ingestor und processor
    # weiter, der Dump ist aber der Stand eines Zeitpunkts.
    with RestoreContainer("db-raw") as box:
        ok, _ = restore_into(box, tmp)
        if not ok:
            tmp.unlink(missing_ok=True)
            typer.echo("Probe fehlgeschlagen; bisheriger Snapshot bleibt.", err=True)
            raise typer.Exit(1)
        tables = parse_counts(box.sql(COUNT_ROWS_SQL))
        hypertables = int(box.sql(HYPERTABLES_SQL) or 0)
        migration = box.sql("select max(filename) from schema_migrations").strip()
        versions = box.sql(
            "select current_setting('server_version') || '|' || extversion "
            "from pg_extension where extname = 'timescaledb'"
        ).strip()
        image = box.image
    postgres, _, timescaledb = versions.partition("|")
    info = {
        "created_at": created_at.isoformat(timespec="seconds"),
        "git_commit": git_commit(),
        "image": image,
        "postgres": postgres,
        "timescaledb": timescaledb,
        "last_migration": migration,
        "hypertables": hypertables,
        "rows_total": sum(tables.values()),
        "tables": tables,
    }
    tmp.replace(SNAPSHOT_DUMP)
    SNAPSHOT_INFO.write_text(
        json.dumps(info, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    typer.echo(
        f"{SNAPSHOT_DUMP.relative_to(ROOT)}: {SNAPSHOT_DUMP.stat().st_size / 1e6:.1f} MB, "
        f"{len(tables)} Tabellen, {info['rows_total']} Zeilen; jetzt committen.",
        err=True,
    )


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
