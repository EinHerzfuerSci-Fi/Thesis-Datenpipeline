"""Schreibstrategien und Batchgrößen gegen die echte Rohdaten-DB (TimescaleDB + Migrationen).

Misst pro Variante Durchsatz, CPU des Clients, CPU des DB-Containers (cgroup) und
geschriebene WAL-Bytes. Die Zeilen werden vorab erzeugt, Parsen ist nicht enthalten
(siehe bench_parse.py).

Voraussetzung: ``python -m pipeline.migrate raw`` ist gelaufen, die DB läuft im Container
``--db-container``. Die Tabellen werden vor jeder Variante geleert.

Aufruf: ``python bench_db.py --dsn postgresql://ingestor:…@localhost/rohdaten
--admin-dsn postgresql://pipeline:…@localhost/rohdaten --db-container tsdb``
"""

import argparse
import subprocess
from datetime import UTC, datetime, timedelta

import psycopg
from datenspec.models import record_adapter
from payloads import data_stream, device_ids
from resources import Sample
from rows import Rows, data_rows, raw_row
from writers import WRITERS

SETUP = (
    "TRUNCATE raw_messages, tcs_captures, measurements, runs, boots, devices CASCADE",
    "INSERT INTO devices (device_id) SELECT unnest(%(devs)s::text[])",
    (
        "INSERT INTO boots (device_id, boot_id, is_placeholder, ts_anchor)"
        " SELECT unnest(%(devs)s::text[]), 1, true, now()"
    ),
    (
        "INSERT INTO runs (device_id, run_id, boot_id, is_placeholder)"
        " SELECT unnest(%(devs)s::text[]), 1, 1, true"
    ),
)


def build_batches(n: int, devices: int, batch: int) -> list[Rows]:
    now = datetime.now(UTC)
    batches: list[Rows] = []
    current = Rows()
    for i, (topic, payload) in enumerate(data_stream(n, devices=devices)):
        ts_received = now + timedelta(milliseconds=i)
        rec = record_adapter.validate_json(payload)
        current.raw.append(raw_row(topic, payload, ts_received, device_id=rec.device_id))
        current.extend(data_rows(rec, ts_received, now))
        if len(current) == batch:
            batches.append(current)
            current = Rows()
    if current:
        batches.append(current)
    return batches


def run_case(
    args: argparse.Namespace, writer: str, batch: int, sync_commit: bool
) -> dict:
    with psycopg.connect(args.admin_dsn, autocommit=True) as admin:
        for stmt in SETUP:
            admin.execute(stmt, {"devs": device_ids(args.devices)})
        admin.execute("CHECKPOINT")
    batches = build_batches(args.n, args.devices, batch)
    with psycopg.connect(args.dsn, autocommit=True) as conn:
        if not sync_commit:
            conn.execute("SET synchronous_commit = off")
        write = WRITERS[writer]
        write(conn, batches[0])  # Aufwärmen: Prepared Statements, temporäre Tabellen
        before = Sample.take(conn, args.db_container)
        for b in batches[1:]:
            write(conn, b)
        delta = Sample.take(conn, args.db_container) - before
    msgs = sum(map(len, batches[1:]))
    return {
        "writer": writer,
        "batch": batch,
        "sync": "on" if sync_commit else "off",
        "msg_s": msgs / delta.wall,
        "client_us": delta.cpu_self / msgs * 1e6,
        "db_us": delta.cpu_db / msgs * 1e6,
        "wal_b": delta.wal / msgs,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dsn", required=True)
    ap.add_argument("--admin-dsn", required=True)
    ap.add_argument("--db-container", default="tsdb")
    ap.add_argument("--n", type=int, default=6000)
    ap.add_argument("--devices", type=int, default=3)
    args = ap.parse_args()
    args.db_container = subprocess.check_output(
        ["docker", "inspect", "-f", "{{.Id}}", args.db_container], text=True
    ).strip()

    cases = [
        ("naive", 1, True),
        ("naive", 1, False),
        ("executemany", 1, True),
        *[
            (w, b, True)
            for w in ("naive", "executemany", "unnest", "copy")
            for b in (30,)
        ],
        *[(w, b, True) for w in ("executemany", "unnest", "copy") for b in (300, 1000)],
        ("copy", 30, False),
    ]
    print(
        f"{args.n} data-Nachrichten (je 1 raw_messages + 1 measurements + 4 tcs_captures),"
        f" {args.devices} Picos\n"
    )
    print(
        f"{'Strategie':12} {'Batch':>5} {'sync':>4} {'Nachr./s':>9} "
        f"{'Client µs':>9} {'DB µs':>7} {'WAL B':>6}   (µs und Bytes pro Nachricht)"
    )
    for writer, batch, sync in cases:
        if args.n < 2 * batch:
            # Der erste Batch wärmt nur auf; danach muss noch etwas zu messen sein.
            print(f"{writer:12} {batch:5} übersprungen, --n kleiner als 2 * Batch")
            continue
        r = run_case(args, writer, batch, sync)
        print(
            f"{r['writer']:12} {r['batch']:5} {r['sync']:>4} {r['msg_s']:9,.0f} "
            f"{r['client_us']:9.0f} {r['db_us']:7.0f} {r['wal_b']:6,.0f}"
        )


if __name__ == "__main__":
    main()
