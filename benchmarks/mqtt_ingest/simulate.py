"""Simulierte Picos: jeder Pico ist ein eigener MQTT-Client und sendet ``data`` mit QoS 1.

Aufruf: ``python simulate.py --picos 3 --hz 10 --duration 60``
"""

import argparse
import random
import time

import paho.mqtt.client as mqtt
from payloads import data_message, device_ids, encode


def run(
    picos: int,
    hz: float,
    duration: float,
    *,
    host: str = "localhost",
    port: int = 1883,
    boot: int = 1,
    run_id: int = 1,
) -> int:
    """Sendet ``picos * hz * duration`` Nachrichten; gibt die Zahl der bestätigten zurück."""
    rng = random.Random(42)
    devs = device_ids(picos)
    clients = []
    for dev in devs:
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"pico-{dev}")
        # Wie auf dem Pico: ausstehende QoS-1-Nachrichten begrenzt, Rest in der Queue.
        c.max_inflight_messages_set(20)
        c.max_queued_messages_set(0)
        c.connect(host, port)
        c.loop_start()
        clients.append(c)

    n = int(hz * duration)
    infos = []
    t0 = time.perf_counter()
    for seq in range(n):
        target = t0 + seq / hz
        if (wait := target - time.perf_counter()) > 0:
            time.sleep(wait)
        ts = int(time.time())
        for dev, c in zip(devs, clients, strict=True):
            msg = data_message(dev, boot, run_id, seq, 10.0 + seq / hz, ts, rng)
            infos.append(c.publish(f"thesis/{dev}/data", encode(msg), qos=1))
    for info in infos:
        info.wait_for_publish(timeout=60)
    for c in clients:
        c.loop_stop()
        c.disconnect()
    return sum(i.is_published() for i in infos)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--picos", type=int, default=3)
    ap.add_argument("--hz", type=float, default=10)
    ap.add_argument("--duration", type=float, default=60)
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=1883)
    args = ap.parse_args()
    sent = run(args.picos, args.hz, args.duration, host=args.host, port=args.port)
    print(f"{sent} Nachrichten bestätigt")


if __name__ == "__main__":
    main()
