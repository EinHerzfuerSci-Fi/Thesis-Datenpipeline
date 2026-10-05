"""Prototyp des MQTT-Ingestors in drei Varianten, nur für ``data``-Nachrichten.

- ``naive``: parst und schreibt jede Nachricht im ``on_message``-Callback, eine
  Transaktion pro Nachricht. paho sendet das PUBACK erst, wenn der Callback zurückkehrt,
  also nach dem Commit.
- ``batch``: der Callback legt die Nachricht nur in eine Queue; ein Writer-Thread
  schreibt alle ``--max-delay`` Sekunden bzw. ab ``--max-batch`` Nachrichten einen Batch.
  paho bestätigt sofort, ein Absturz verliert den noch nicht geschriebenen Batch.
- ``batch_ack``: wie ``batch``, aber mit ``manual_ack``: das PUBACK geht erst nach dem
  Commit raus. Was nicht committet ist, stellt der Broker nach einem Neustart erneut zu.

Beim Beenden (SIGINT/SIGTERM) gibt der Prozess seine Kennzahlen als JSON aus.
"""

import argparse
import json
import queue
import signal
import statistics
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime

import paho.mqtt.client as mqtt
import psycopg
from datenspec.models import record_adapter
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties
from pydantic import ValidationError
from resources import self_cpu_s, self_max_rss_b
from rows import Rows, data_rows, raw_row
from writers import WRITERS


@dataclass(slots=True)
class Received:
    topic: str
    payload: bytes
    ts_received: datetime
    t_recv: float
    dup: bool
    retained: bool
    mid: int
    qos: int


class Ingestor:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.mode = args.mode
        self.write = WRITERS[args.writer]
        self.queue: queue.SimpleQueue[Received] = queue.SimpleQueue()
        self.conn = psycopg.connect(args.dsn, autocommit=True)
        if args.no_sync_commit:
            self.conn.execute("SET synchronous_commit = off")
        self.known: set[tuple] = set()
        self.anchor = datetime.now(UTC)
        self.latencies: list[float] = []
        self.batches = 0
        self.stop = threading.Event()

        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=args.client_id,
            protocol=mqtt.MQTTv5 if args.protocol == "v5" else mqtt.MQTTv311,
            # Nur MQTT 3.1.1: persistente Session über clean_session.
            clean_session=None if args.protocol == "v5" else False,
            manual_ack=self.mode == "batch_ack",
        )
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message

    # MQTT -----------------------------------------------------------------------------

    def connect(self) -> None:
        if self.args.protocol == "v311":
            self.client.connect(self.args.mqtt_host, self.args.mqtt_port)
            return
        props = Properties(PacketTypes.CONNECT)
        # Persistente Session: der Broker hält Abo und Nachrichten 7 Tage lang.
        props.SessionExpiryInterval = 7 * 24 * 3600
        props.ReceiveMaximum = self.args.receive_maximum
        self.client.connect(
            self.args.mqtt_host, self.args.mqtt_port, clean_start=False, properties=props
        )

    def _on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        client.subscribe("thesis/+/#", qos=1)

    def _on_message(self, client, userdata, msg: mqtt.MQTTMessage) -> None:
        rec = Received(
            msg.topic,
            msg.payload,
            datetime.now(UTC),
            time.perf_counter(),
            bool(msg.dup),
            bool(msg.retain),
            msg.mid,
            msg.qos,
        )
        if self.mode == "naive":
            self._flush([rec])
        else:
            self.queue.put(rec)

    # Schreiben --------------------------------------------------------------------------

    def _to_rows(self, batch: list[Received]) -> Rows:
        rows = Rows()
        for r in batch:
            try:
                data = record_adapter.validate_json(r.payload)
            except ValidationError as exc:
                rows.raw.append(
                    raw_row(
                        r.topic,
                        r.payload,
                        r.ts_received,
                        dup=r.dup,
                        retained=r.retained,
                        parse_error=str(exc)[:500],
                    )
                )
                continue
            rows.raw.append(
                raw_row(
                    r.topic,
                    r.payload,
                    r.ts_received,
                    dup=r.dup,
                    retained=r.retained,
                    device_id=data.device_id,
                )
            )
            # Der Prototyp schreibt nur data, und data hat immer eine Messreihe.
            if data.run is None:
                continue
            self._ensure(data.device_id, data.boot, data.run)
            rows.extend(data_rows(data, r.ts_received, self.anchor))
        return rows

    def _ensure(self, dev: str, boot: int, run: int) -> None:
        """Platzhalter für unbekannte Picos, Boots und Messreihen, je einmal pro Prozess."""
        key = (dev, boot, run)
        if key in self.known:
            return
        with self.conn.transaction():
            self.conn.execute(
                "INSERT INTO devices (device_id) VALUES (%s) ON CONFLICT DO NOTHING",
                (dev,),
            )
            self.conn.execute(
                "INSERT INTO boots (device_id, boot_id, is_placeholder, ts_anchor)"
                " VALUES (%s, %s, true, %s) ON CONFLICT DO NOTHING",
                (dev, boot, self.anchor),
            )
            self.conn.execute(
                "INSERT INTO runs (device_id, run_id, boot_id, is_placeholder)"
                " VALUES (%s, %s, %s, true) ON CONFLICT DO NOTHING",
                (dev, run, boot),
            )
        self.known.add(key)

    def _flush(self, batch: list[Received]) -> None:
        self.write(self.conn, self._to_rows(batch))
        t = time.perf_counter()
        self.latencies.extend(t - r.t_recv for r in batch)
        self.batches += 1
        if self.mode == "batch_ack":
            for r in batch:
                self.client.ack(r.mid, r.qos)

    def writer_loop(self) -> None:
        max_batch, max_delay = self.args.max_batch, self.args.max_delay
        while not self.stop.is_set():
            try:
                first = self.queue.get(timeout=0.2)
            except queue.Empty:
                continue
            batch = [first]
            deadline = first.t_recv + max_delay
            while len(batch) < max_batch:
                # Was schon wartet, kommt immer mit. Die Frist begrenzt nur das Warten auf
                # neue Nachrichten; sonst schrumpfen die Batches bei Rückstau auf eine
                # Nachricht, weil jede wartende Nachricht ihre Frist schon überschritten hat.
                try:
                    batch.append(self.queue.get_nowait())
                    continue
                except queue.Empty:
                    pass
                timeout = deadline - time.perf_counter()
                if timeout <= 0:
                    break
                try:
                    batch.append(self.queue.get(timeout=timeout))
                except queue.Empty:
                    break
            self._flush(batch)

    def run(self) -> None:
        self.connect()
        writer = None
        if self.mode != "naive":
            writer = threading.Thread(target=self.writer_loop, daemon=True)
            writer.start()
        self.client.loop_start()
        self.stop.wait()
        self.client.loop_stop()
        if writer:
            writer.join()

    def report(self) -> dict:
        lat = sorted(self.latencies) or [0.0]
        q = statistics.quantiles(lat, n=100) if len(lat) > 1 else [lat[0]] * 99
        return {
            "messages": len(self.latencies),
            "batches": self.batches,
            "cpu_s": self_cpu_s(),
            "max_rss_b": self_max_rss_b(),
            "lat_p50_ms": q[49] * 1e3,
            "lat_p95_ms": q[94] * 1e3,
            "lat_max_ms": lat[-1] * 1e3,
        }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--mode", choices=("naive", "batch", "batch_ack"), default="batch_ack"
    )
    ap.add_argument("--writer", choices=tuple(WRITERS), default="copy")
    ap.add_argument("--dsn", required=True)
    ap.add_argument("--mqtt-host", default="localhost")
    ap.add_argument("--mqtt-port", type=int, default=1883)
    ap.add_argument("--client-id", default="pipeline-ingestor")
    ap.add_argument("--max-batch", type=int, default=1000)
    ap.add_argument("--max-delay", type=float, default=1.0)
    ap.add_argument("--receive-maximum", type=int, default=65535)
    ap.add_argument("--protocol", choices=("v5", "v311"), default="v5")
    ap.add_argument("--no-sync-commit", action="store_true")
    args = ap.parse_args()

    ing = Ingestor(args)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: ing.stop.set())
    ing.run()
    print(json.dumps(ing.report()), flush=True)


if __name__ == "__main__":
    main()
