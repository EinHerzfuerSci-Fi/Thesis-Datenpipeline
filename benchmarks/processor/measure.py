"""Messung des processor (docs/plan-processor.md, Schritt 13).

Startet eine eigene TimescaleDB im Container (wie die Integrationstests), legt die
Migrationen an, landet die Nachrichten des Szenarios ``soak_1h`` (3 Picos, 10 Hz, 1 h;
``--pace instant``) als ``ingestor`` an und misst:

1. Rückstau: alles mit dem echten Dienst (``ProcessorService``, in-process) verarbeiten.
2. Neuaufbau: ``pipeline.migrate.rebuild`` und erneut verarbeiten.
3. Abfragen: Fenster, erster Batch eines Durchlaufs, ``processing_backlog`` (vollständig),
   jeweils mit ``EXPLAIN ANALYZE``.

Aufruf aus dem Wurzelverzeichnis (Docker nötig):

    uv run python benchmarks/processor/measure.py [--scenario soak_1h] [--out ergebnis.json]

Die Zahlen hängen vom Host ab; Verhältnisse und Größenordnung sind übertragbar.
"""

import argparse
import json
import logging
import socket
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, LiteralString

import psycopg
from pydantic import SecretStr
from testcontainers.core.container import DockerContainer

from picosim.scenarios import SCENARIOS
from picosim.world import run_scenario
from pipeline.common.config.db import RawDbSettings, Target
from pipeline.common.config.network import NetworkSettings
from pipeline.common.db import DbOutage, connect
from pipeline.common.decode import decode_payload
from pipeline.common.raw_store import RawMessage, copy_raw_messages
from pipeline.common.topics import classify
from pipeline.migrate import MigrateRawDbSettings, apply_migrations, bootstrap
from pipeline.migrate.rebuild import rebuild
from pipeline.processing.service import ProcessorService

REPO = Path(__file__).resolve().parents[2]
IMAGE = "timescale/timescaledb:2.30.1-pg18"
DB = "rohdaten"
SUPER = "pipeline"
ROLES = ("migrator", "ingestor", "processor", "evaluator", "grafana_ro")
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


def land(network: NetworkSettings, scenario: str) -> int:
    manifest = run_scenario(SCENARIOS[scenario], seed=0)
    rows = []
    for s in manifest.sent:
        decoded = decode_payload(s.payload)
        rows.append(
            RawMessage(
                ts_received=datetime.fromtimestamp(s.t, UTC),
                source="mqtt",
                payload=decoded.text,
                topic=s.topic,
                device_id=classify(s.topic).sender_device_id,
                mqtt_dup=False,
                mqtt_retained=s.retain,
                decode_note=decoded.note,
            )
        )
    with connect(network, settings("ingestor")) as conn, conn.transaction():
        copy_raw_messages(conn, rows)
    return len(rows)


def scalar(network: NetworkSettings, query: LiteralString) -> Any:
    with connect(network, settings("migrator"), autocommit=True) as conn:
        row = conn.execute(query).fetchone()
    return row[0] if row else None


def process_all(network: NetworkSettings, total: int) -> dict[str, float]:
    """Dienst in-process laufen lassen, bis alles verarbeitet ist."""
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
    elapsed = time.monotonic() - start
    cpu = time.process_time() - cpu_before
    stop.set()
    thread.join(30)
    return {
        "messages": total,
        "seconds": round(elapsed, 2),
        "messages_per_s": round(total / elapsed),
        "processor_cpu_s": round(cpu, 2),
        "processor_cpu_us_per_message": round(cpu / total * 1e6),
    }


def explain_ms(network: NetworkSettings, query: LiteralString) -> float:
    with connect(network, settings("processor"), autocommit=True) as conn:
        plan = conn.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + query).fetchone()
    if plan is None:
        msg = "EXPLAIN ohne Ergebnis"
        raise RuntimeError(msg)
    return round(plan[0][0]["Execution Time"], 2)


def queries(network: NetworkSettings) -> dict[str, float]:
    not_processed: LiteralString = (
        " AND NOT EXISTS (SELECT 1 FROM raw_processing p"
        " WHERE p.raw_id = m.id AND p.ts_received = m.ts_received)"
    )
    return {
        "window_ms": explain_ms(
            network,
            "SELECT m.id FROM raw_messages m"  # noqa: S608 (nur Literale)
            " WHERE m.ts_received >= now() - interval '10 minutes'"
            + not_processed
            + " ORDER BY m.ts_received, m.id LIMIT 1000",
        ),
        "sweep_first_batch_ms": explain_ms(
            network,
            "SELECT m.id FROM raw_messages m WHERE (m.ts_received, m.id) >"  # noqa: S608
            " ('1970-01-01', 0)"
            + not_processed
            + " ORDER BY m.ts_received, m.id LIMIT 1000",
        ),
        "processing_backlog_ms": explain_ms(
            network, "SELECT count(*) FROM processing_backlog"
        ),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", default="soak_1h")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING)
    container, network = start_db()
    try:
        total = land(network, args.scenario)
        result: dict[str, Any] = {"scenario": args.scenario, "raw_messages": total}
        result["backlog"] = process_all(network, total)
        result["queries_all_processed"] = queries(network)
        with connect(network, settings("migrator"), autocommit=True) as conn:
            start = time.monotonic()
            rebuild(conn)
            result["rebuild_truncate_s"] = round(time.monotonic() - start, 2)
        result["rebuild"] = process_all(network, total)
        result["table_sizes_mb"] = {
            table: round(scalar(network, f"SELECT hypertable_size('{table}')") / 1e6, 1)
            for table in (
                "raw_messages",
                "raw_processing",
                "measurements",
                "tcs_captures",
            )
        }
    finally:
        container.stop()
    text = json.dumps(result, indent=2, ensure_ascii=False)
    print(text)
    if args.out:
        args.out.write_text(text + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
