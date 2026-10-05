"""Ende-zu-Ende-Messung: simulierte Picos → Mosquitto → Ingestor → TimescaleDB.

Varianten (``--modes``): ``naive``, ``batch``, ``batch_ack`` sind der Prototyp
(``ingestor_proto.py``, ETL, schreibt auch die Datentabellen); ``service`` ist der echte
Dienst ``python -m pipeline.ingest_mqtt`` aus dem Projekt (ELT, nur ``raw_messages``).
Für ``service`` muss die Projektumgebung existieren (``uv sync`` im Wurzelverzeichnis);
``--service-python`` zeigt auf deren Python.

Szenarien:

- ``steady``: Ingestor läuft, die Picos senden gleichmäßig. Gemessen werden CPU und
  Speicher von Ingestor, Broker und DB, Latenz Empfang → Commit und Verluste.
- ``backlog``: Ingestor ist offline, während die Picos senden (Wartung, Absturz); danach
  startet er und arbeitet den Rückstau aus seiner persistenten Session ab.

Der Broker läuft für jede Variante frisch im Container ``bench-mqtt`` mit der Konfiguration
``--broker-conf``; die DB-Tabellen werden vorher geleert.

Aufruf: ``python run_e2e.py steady --modes naive batch batch_ack --picos 3 --hz 10
--duration 60 --broker-conf mosquitto/tuned.conf --dsn … --admin-dsn …``
"""

import argparse
import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

import psutil
import psycopg
import simulate
from psycopg.conninfo import conninfo_to_dict
from resources import container_cpu_s, container_mem_b

HERE = Path(__file__).parent
REPO = HERE.parents[1]
BROKER_IMAGE = "eclipse-mosquitto:2.1.2-alpine"
TRUNCATE = (
    "TRUNCATE raw_messages, tcs_captures, measurements, runs, boots, devices,"
    " ingest_events CASCADE"
)
_SERVICE_METRICS: dict[int, int] = {}


def start_broker(conf: Path, image: str, port: int) -> str:
    subprocess.run(["docker", "rm", "-f", "bench-mqtt"], capture_output=True, check=False)
    cid = subprocess.check_output(
        [
            "docker",
            "run",
            "-d",
            "--name",
            "bench-mqtt",
            "-p",
            f"{port}:1883",
            "-v",
            f"{conf.resolve()}:/mosquitto/config/mosquitto.conf:ro",
            image,
        ],
        text=True,
    ).strip()
    for _ in range(50):
        try:
            socket.create_connection(("localhost", port), timeout=0.2).close()
        except OSError:
            time.sleep(0.1)
        else:
            return cid
    raise RuntimeError("Broker startet nicht")


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start_service(args: argparse.Namespace, *, settle: bool) -> subprocess.Popen:
    """Den echten Dienst mit Umgebung aus ``--dsn`` starten (ohne ``.env`` des Repos)."""
    dsn = conninfo_to_dict(args.dsn)
    port = _free_port()
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("RAW_DB_", "MQTT_", "RESULTS_DB_"))
    }
    env |= {
        "MQTT_HOST": "localhost",
        "MQTT_PORT": str(args.mqtt_port),
        "RAW_DB_HOST": str(dsn.get("host", "localhost")),
        "RAW_DB_PORT": str(dsn.get("port", 5432)),
        "RAW_DB_NAME": str(dsn["dbname"]),
        "RAW_DB_USER": str(dsn["user"]),
        "RAW_DB_PASSWORD": str(dsn["password"]),
        "METRICS_PORT": str(port),
    }
    proc = subprocess.Popen(
        [str(args.service_python), "-m", "pipeline.ingest_mqtt"],
        env=env,
        cwd=tempfile.gettempdir(),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    _SERVICE_METRICS[proc.pid] = port
    if settle:
        time.sleep(3.0)  # Import, DB, Verbindung, Abo
    return proc


def _metrics(port: int) -> str:
    url = f"http://127.0.0.1:{port}/metrics"
    with urllib.request.urlopen(url, timeout=2) as response:
        return response.read().decode()


def _quantile_ms(text: str, name: str, q: float) -> float | None:
    """Quantil aus einem Prometheus-Histogramm, linear interpoliert wie in PromQL."""
    buckets = sorted(
        (float("inf") if le == "+Inf" else float(le), float(count))
        for le, count in re.findall(
            rf'^{name}_bucket{{le="([^"]+)"}} (\S+)$', text, re.MULTILINE
        )
    )
    if not buckets or buckets[-1][1] == 0:
        return None
    rank = q * buckets[-1][1]
    lower_le, lower_count = 0.0, 0.0
    for le, count in buckets:
        if count >= rank:
            if le == float("inf"):
                return lower_le * 1e3
            share = (
                (rank - lower_count) / (count - lower_count) if count > lower_count else 0
            )
            return (lower_le + (le - lower_le) * share) * 1e3
        lower_le, lower_count = le, count
    return None


def _metric(text: str, name: str) -> float:
    match = re.search(rf"^{name} (\S+)$", text, re.MULTILINE)
    return float(match.group(1)) if match else 0.0


def stop_service(proc: subprocess.Popen) -> dict:
    """Kennzahlen aus dem Metrik-Endpunkt holen, dann per SIGTERM beenden."""
    text = _metrics(_SERVICE_METRICS.pop(proc.pid))
    rss = psutil.Process(proc.pid).memory_info().rss
    proc.send_signal(signal.SIGTERM)
    proc.wait(timeout=30)
    name = "pipeline_mqtt_store_duration_seconds"
    return {
        # Aktueller statt maximaler RSS: der Dienst meldet kein Maximum.
        "max_rss_b": rss,
        "lat_p50_ms": _quantile_ms(text, name, 0.5),
        "lat_p95_ms": _quantile_ms(text, name, 0.95),
        "lat_max_ms": None,
        "batches": _metric(text, "pipeline_mqtt_batch_messages_count"),
    }


def start_ingestor(
    args: argparse.Namespace, mode: str, *, settle: bool = True
) -> subprocess.Popen:
    if mode == "service":
        return start_service(args, settle=settle)
    cmd = [
        sys.executable,
        str(HERE / "ingestor_proto.py"),
        "--mode",
        mode,
        "--writer",
        # Die naive Variante schreibt bewusst Zeile für Zeile.
        "naive" if mode == "naive" else args.writer,
        "--dsn",
        args.dsn,
        "--mqtt-port",
        str(args.mqtt_port),
        "--max-delay",
        str(args.max_delay),
        "--receive-maximum",
        str(args.receive_maximum),
        "--protocol",
        args.protocol,
    ]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)
    if settle:
        time.sleep(2.0)  # Import, Verbindung, Abo
    return proc


def stop_ingestor(proc: subprocess.Popen) -> dict:
    if proc.pid in _SERVICE_METRICS:
        return stop_service(proc)
    proc.send_signal(signal.SIGINT)
    out, _ = proc.communicate(timeout=30)
    return json.loads(out.strip().splitlines()[-1])


def stored(admin: psycopg.Connection) -> int:
    row = admin.execute("SELECT count(*) FROM raw_messages").fetchone()
    return row[0] if row else 0


def wait_drained(admin: psycopg.Connection, expected: int, timeout: float) -> float:
    """Wartet, bis ``expected`` Nachrichten gespeichert sind oder nichts mehr kommt."""
    t0 = time.perf_counter()
    last, last_change = -1, t0
    while time.perf_counter() - t0 < timeout:
        n = stored(admin)
        if n >= expected:
            break
        if n != last:
            last, last_change = n, time.perf_counter()
        elif time.perf_counter() - last_change > 5:
            break
        time.sleep(0.1)
    return time.perf_counter() - t0


def steady(args: argparse.Namespace, mode: str, db_cid: str, admin) -> dict:
    mq_cid = start_broker(args.broker_conf, args.broker_image, args.mqtt_port)
    proc = start_ingestor(args, mode)
    p = psutil.Process(proc.pid)
    c0 = (p.cpu_times(), container_cpu_s(db_cid), container_cpu_s(mq_cid))
    t0 = time.perf_counter()
    sent = simulate.run(args.picos, args.hz, args.duration, port=args.mqtt_port)
    drain = wait_drained(admin, sent, 120)
    wall = time.perf_counter() - t0
    ct = p.cpu_times()
    ing_cpu = (ct.user + ct.system) - (c0[0].user + c0[0].system)
    db_cpu = container_cpu_s(db_cid) - c0[1]
    mq_cpu = container_cpu_s(mq_cid) - c0[2]
    mq_mem = container_mem_b(mq_cid)
    rep = stop_ingestor(proc)
    n = stored(admin)
    return {
        "mode": mode,
        "sent": sent,
        "stored": n,
        "lost": sent - n,
        "rate": sent / args.duration,
        "ing_cpu_pct": ing_cpu / wall * 100,
        "db_cpu_pct": db_cpu / wall * 100,
        "mq_cpu_pct": mq_cpu / wall * 100,
        "ing_us_msg": ing_cpu / max(n, 1) * 1e6,
        "ing_rss_mb": rep["max_rss_b"] / 2**20,
        "mq_mem_mb": mq_mem / 2**20,
        "lat_p50_ms": rep["lat_p50_ms"],
        "lat_p95_ms": rep["lat_p95_ms"],
        "lat_max_ms": rep["lat_max_ms"],
        "batches": rep["batches"],
        "drain_s": drain,
    }


def backlog(args: argparse.Namespace, mode: str, db_cid: str, admin) -> dict:
    start_broker(args.broker_conf, args.broker_image, args.mqtt_port)
    # Einmal verbinden, damit der Broker die persistente Session mit Abo anlegt.
    stop_ingestor(start_ingestor(args, mode))
    sent = simulate.run(args.picos, args.hz, args.duration, port=args.mqtt_port)
    # Gemessen ab Prozessstart, also einschließlich Import und Verbindungsaufbau (~1 s).
    proc = start_ingestor(args, mode, settle=False)
    drain = wait_drained(admin, sent, 600)
    rep = stop_ingestor(proc)
    n = stored(admin)
    return {
        "mode": mode,
        "sent": sent,
        "stored": n,
        "lost": sent - n,
        "drain_s": drain,
        "drain_rate": n / drain,
        "batches": rep["batches"],
        "ing_rss_mb": rep["max_rss_b"] / 2**20,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", choices=("steady", "backlog"))
    ap.add_argument(
        "--modes",
        nargs="+",
        choices=("naive", "batch", "batch_ack", "service"),
        default=["naive", "batch", "batch_ack"],
    )
    ap.add_argument(
        "--service-python",
        type=Path,
        default=REPO
        / ".venv"
        / ("Scripts/python.exe" if os.name == "nt" else "bin/python"),
        help="Python der Projektumgebung für --modes service",
    )
    ap.add_argument("--writer", default="copy")
    ap.add_argument("--picos", type=int, default=3)
    ap.add_argument("--hz", type=float, default=10)
    ap.add_argument("--duration", type=float, default=60)
    ap.add_argument("--max-delay", type=float, default=1.0)
    ap.add_argument("--receive-maximum", type=int, default=65535)
    ap.add_argument("--protocol", choices=("v5", "v311"), default="v5")
    ap.add_argument("--broker-conf", type=Path, default=HERE / "mosquitto" / "tuned.conf")
    ap.add_argument("--broker-image", default=BROKER_IMAGE)
    # Anderer Port als 1883, wenn der Broker aus compose.yaml schon läuft.
    ap.add_argument("--mqtt-port", type=int, default=1883)
    ap.add_argument("--dsn", required=True)
    ap.add_argument("--admin-dsn", required=True)
    ap.add_argument("--db-container", default="tsdb")
    args = ap.parse_args()

    db_cid = subprocess.check_output(
        ["docker", "inspect", "-f", "{{.Id}}", args.db_container], text=True
    ).strip()
    run_scenario = steady if args.scenario == "steady" else backlog
    with psycopg.connect(args.admin_dsn, autocommit=True) as admin:
        for mode in args.modes:
            admin.execute(TRUNCATE)
            res = run_scenario(args, mode, db_cid, admin)
            res |= {
                "broker_conf": str(args.broker_conf),
                "protocol": args.protocol,
                "picos": args.picos,
                "hz": args.hz,
            }
            print(json.dumps(res), flush=True)
    subprocess.run(["docker", "rm", "-f", "bench-mqtt"], capture_output=True, check=False)


if __name__ == "__main__":
    main()
