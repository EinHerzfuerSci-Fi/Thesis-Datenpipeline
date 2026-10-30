"""Pipeline-Dienste als Subprozess für Integrationstests (Ingestor, processor) und
Hilfen zum Warten und Publizieren. Die Fixtures stehen in ``conftest.py``."""

import json
import os
import signal
import subprocess
import sys
import time
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import paho.mqtt.client as mqtt
import pytest
from containers import Broker, RawDb


def wait_until(check: Callable[[], bool], timeout_s: float = 20, what: str = "") -> None:
    deadline = time.monotonic() + timeout_s
    while not check():
        if time.monotonic() > deadline:
            pytest.fail(f"Zeitüberschreitung: {what}")
        time.sleep(0.1)


@dataclass
class Service:
    """Ein Dienst als Subprozess; Log als JSON-Zeilen in ``log_path``."""

    proc: subprocess.Popen[bytes]
    metrics_port: int
    log_path: Path

    def stop(self, timeout_s: float = 12) -> int:
        self.proc.send_signal(signal.SIGTERM)
        return self.proc.wait(timeout_s)

    def kill(self) -> None:
        self.proc.kill()
        self.proc.wait()

    def logs(self) -> list[dict[str, Any]]:
        lines = self.log_path.read_text(encoding="utf-8").splitlines()
        return [json.loads(line) for line in lines if line.startswith("{")]

    def metric(self, name: str) -> float:
        url = f"http://127.0.0.1:{self.metrics_port}/metrics"
        with urllib.request.urlopen(url, timeout=2) as response:
            text = response.read().decode()
        for line in text.splitlines():
            if line.startswith((name + " ", name + "{")):
                return float(line.rsplit(" ", 1)[1])
        return 0.0


# Bisheriger Name in den Tests des Ingestors.
Ingestor = Service


def launch(
    module: str,
    env: Mapping[str, str],
    log_path: Path,
    metrics_port: int,
    args: Sequence[str] = (),
) -> Service:
    """``python -m <module> <args>`` mit ``env`` (ergänzt um die Umgebung ohne DB-/MQTT-
    Variablen); ``cwd`` ist der Ordner des Logs, damit kein ``.env`` des Repos gelesen
    wird."""
    full = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("RAW_DB_", "MQTT_", "RESULTS_DB_"))
    } | dict(env)
    with log_path.open("wb") as out:
        proc = subprocess.Popen(  # noqa: S603 (feste Argumente, Modul aus den Tests)
            [sys.executable, "-m", module, *args],
            env=full,
            cwd=log_path.parent,
            stdout=out,
            stderr=subprocess.STDOUT,
        )
    return Service(proc, metrics_port, log_path)


def connected_count(raw_db: RawDb) -> int:
    return raw_db.scalar("SELECT count(*) FROM ingest_events WHERE event = 'connected'")


def wait_connected(raw_db: RawDb, count: int = 1) -> None:
    wait_until(lambda: connected_count(raw_db) >= count, what="Ingestor verbunden")
    # Das Abo geht in on_connect raus; kurz Zeit geben, bevor publiziert wird.
    time.sleep(0.5)


def publish(
    broker: Broker,
    messages: list[tuple[str, bytes]],
    *,
    retain: bool = False,
) -> None:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="test-publisher")
    client.max_inflight_messages_set(1000)
    client.connect(broker.host, broker.port)
    client.loop_start()
    try:
        infos = [client.publish(t, p, qos=1, retain=retain) for t, p in messages]
        for info in infos:
            info.wait_for_publish(10)
    finally:
        client.disconnect()
        client.loop_stop()
