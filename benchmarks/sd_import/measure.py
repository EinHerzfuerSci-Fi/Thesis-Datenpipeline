"""Messung des SD-Importers (docs/plan-sd-import.md, Schritt 8).

Startet eine eigene TimescaleDB im Container (wie die Integrationstests), legt die
Migrationen an, lässt ``picosim`` eine 24-h-Datei bei 1 Hz schreiben (ein Pico, eine
Messreihe, ``--pace instant``) und misst:

1. ``import_file`` als ``ingestor``: Dauer gesamt, davon Archiv (Kopie + Hash) und
   Transaktion (zählen + ``COPY``); Vergleich mit ``PROCESSING_WINDOW_S`` (5.3).
2. ``processor`` (``ProcessorService``, in-process), bis alle Zeilen verarbeitet und der
   Import abgeschlossen ist.

Aufruf aus dem Wurzelverzeichnis (Docker nötig):

    uv run python benchmarks/sd_import/measure.py [--hours 24] [--out ergebnis.json]

Die Zahlen hängen vom Host ab; Verhältnisse und Größenordnung sind übertragbar.
"""

import argparse
import json
import logging
import socket
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, LiteralString

import psycopg
from pydantic import SecretStr
from testcontainers.core.container import DockerContainer

from picosim.device import PicoConfig
from picosim.scenarios import Scenario
from picosim.world import World, run_scenario
from pipeline.common.config.db import RawDbSettings, Target
from pipeline.common.config.network import NetworkSettings
from pipeline.common.config.pipeline import PROCESSING_WINDOW_S
from pipeline.common.db import DbOutage, connect
from pipeline.migrate import MigrateRawDbSettings, apply_migrations, bootstrap
from pipeline.processing.service import ProcessorService
from pipeline.sd_import import core as core_module
from pipeline.sd_import import land as land_module
from pipeline.sd_import.core import import_file

REPO = Path(__file__).resolve().parents[2]
IMAGE = "timescale/timescaledb:2.30.1-pg18"
DB = "rohdaten"
SUPER = "pipeline"
ROLES = ("migrator", "ingestor", "processor", "evaluator", "grafana_ro", "cmd_bridge")
log = logging.getLogger("measure")


def pw(role: str) -> str:
    return f"{role}-bench-pw"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def settings(role: str) -> RawDbSettings:
    return RawDbSettings(name=DB, user=role, password=SecretStr(pw(role)))


def start_db() -> tuple[DockerContainer, NetworkSettings]:
    port = free_port()
    container = (
        DockerContainer(IMAGE)
        .with_env("POSTGRES_DB", DB)
        .with_env("POSTGRES_USER", SUPER)
        .with_env("POSTGRES_PASSWORD", pw(SUPER))
        .with_env("TIMESCALEDB_TELEMETRY", "off")
        .with_bind_ports(5432, port)
    )
    container.start()
    network = NetworkSettings(raw_db_host="127.0.0.1", raw_db_port=port)
    deadline = time.monotonic() + 90
    stable = 0
    while stable < 2:
        try:
            with connect(network, settings(SUPER), connect_timeout=2) as conn:
                conn.execute("SELECT 1")
            stable += 1
            time.sleep(1)
        except psycopg.OperationalError:
            stable = 0
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)
    migrate = MigrateRawDbSettings(
        name=DB,
        user=SUPER,
        password=SecretStr(pw(SUPER)),
        **{f"{role}_password": SecretStr(pw(role)) for role in ROLES},
    )
    bootstrap(network, migrate, REPO / "db" / "raw")
    apply_migrations(network, migrate, REPO / "db" / "raw")
    return container, network


def write_file(hours: float, sd_dir: Path) -> Path:
    """Ein Pico, eine Messreihe über ``hours`` Stunden bei 1 Hz, als SD-Datei."""
    duration = int(hours * 3600)

    def script(w: World) -> None:
        w.at(5, lambda: w.laptop.start(w.picos[0].dev, dur=duration))

    scenario = Scenario(
        "measure_sd", "24-h-Datei bei 1 Hz", duration + 20, (PicoConfig(),), script
    )
    manifest = run_scenario(scenario, seed=0, sd_dir=sd_dir)
    (sd_file,) = [f for f in manifest.sd_files if f.boot == 0]
    return sd_dir / sd_file.relative


def scalar(network: NetworkSettings, query: LiteralString) -> Any:
    with connect(network, settings("migrator"), autocommit=True) as conn:
        row = conn.execute(query).fetchone()
    return row[0] if row else None


def measure_import(network: NetworkSettings, path: Path, archive: Path) -> dict[str, Any]:
    """``import_file`` mit Zeitstempeln um Archiv und Transaktion."""
    marks: dict[str, float] = {}
    real_copy = core_module.copy_hashing
    real_land = land_module.land_file

    def timed_copy(*args: Any, **kwargs: Any) -> Any:
        marks["archive_start"] = time.monotonic()
        try:
            return real_copy(*args, **kwargs)
        finally:
            marks["archive_end"] = time.monotonic()

    def timed_land(*args: Any, **kwargs: Any) -> Any:
        marks["land_start"] = time.monotonic()
        try:
            return real_land(*args, **kwargs)
        finally:
            marks["land_end"] = time.monotonic()

    core_module.copy_hashing = timed_copy
    core_module.land_file = timed_land
    try:
        cpu_before = time.process_time()
        start = time.monotonic()
        with connect(network, settings("ingestor"), autocommit=True) as conn:
            result = import_file(conn, path, archive_root=archive)
        elapsed = time.monotonic() - start
        cpu = time.process_time() - cpu_before
    finally:
        core_module.copy_hashing = real_copy
        core_module.land_file = real_land
    size = path.stat().st_size
    return {
        "status": result.status,
        "lines": result.lines,
        "lines_total": result.lines_total,
        "size_mb": round(size / 1e6, 1),
        "seconds": round(elapsed, 2),
        "archive_s": round(marks["archive_end"] - marks["archive_start"], 2),
        "transaction_s": round(marks["land_end"] - marks["land_start"], 2),
        "lines_per_s": round(result.lines / elapsed),
        "mb_per_s": round(size / 1e6 / elapsed, 1),
        "importer_cpu_s": round(cpu, 2),
        "window_s": PROCESSING_WINDOW_S,
        "transaction_within_window": marks["land_end"] - marks["land_start"]
        < PROCESSING_WINDOW_S,
    }


def process_all(network: NetworkSettings, total: int) -> dict[str, Any]:
    """processor in-process, bis alle Zeilen verarbeitet und der Import abgeschlossen ist."""
    stop = threading.Event()
    service = ProcessorService(
        lambda: connect(network, settings("processor"), autocommit=True),
        stop=stop,
        version="bench",
        outage=DbOutage(log, Target.RAW),
        poll_s=0.2,
    )
    cpu_before = time.process_time()
    start = time.monotonic()
    thread = threading.Thread(target=service.run, daemon=True)
    thread.start()
    while scalar(network, "SELECT count(*) FROM raw_processing") < total:
        time.sleep(0.5)
    processed = time.monotonic() - start
    while scalar(network, "SELECT count(*) FROM imports WHERE status = 'landed'") > 0:
        time.sleep(0.2)
    closed = time.monotonic() - start
    cpu = time.process_time() - cpu_before
    stop.set()
    thread.join(30)
    return {
        "messages": total,
        "seconds": round(processed, 2),
        "messages_per_s": round(total / processed),
        "import_closed_after_s": round(closed, 2),
        "import_status": scalar(network, "SELECT status FROM imports"),
        "processor_cpu_s": round(cpu, 2),
        "results": dict(
            connect(network, settings("migrator"), autocommit=True)
            .execute("SELECT result, count(*) FROM raw_processing GROUP BY result")
            .fetchall()
        ),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hours", type=float, default=24.0)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING)

    with tempfile.TemporaryDirectory(prefix="sd-measure-") as tmp:
        sd_dir = Path(tmp) / "sd"
        started = time.monotonic()
        path = write_file(args.hours, sd_dir)
        generated_s = round(time.monotonic() - started, 1)
        container, network = start_db()
        try:
            importer = measure_import(network, path, Path(tmp) / "archive")
            processor = process_all(network, importer["lines"])
        finally:
            container.stop()
    result = {
        "hours": args.hours,
        "generate_s": generated_s,
        "importer": importer,
        "processor": processor,
    }
    text = json.dumps(result, indent=2, ensure_ascii=False)
    print(text)
    if args.out:
        args.out.write_text(text + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
