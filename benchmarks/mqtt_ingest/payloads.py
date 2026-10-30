"""Realistische Testnachrichten im Format von Schema v2 (datenspec v0.3.0).

Ein ``data``-Datensatz enthält vier TCS3448-Messungen (dark, nir, blue, vis) und ist
damit etwa 2 KB groß, wie in ADR 0001, D1 angenommen.
"""

import json
import random
import time

FW = "0.4.1+17b375f"


def device_ids(n: int) -> list[str]:
    return [f"{0xE661410403200000 + i:016x}" for i in range(n)]


def _capture(ill: str, dt: int, rng: random.Random) -> dict:
    led = {"nir": 0.0, "blue": 0.0, "vis": 0.0}
    if ill != "dark":
        led[ill] = round(rng.uniform(0.2, 1.0), 3)
    raw = {
        k: rng.randint(0, 65535)
        for k in ("f1", "f2", "f3", "f4", "f5", "f6", "f7", "f8", "fz", "fy", "fxl")
    }
    raw |= {
        "nir": rng.randint(0, 65535),
        "vis": rng.randint(0, 65535),
        "vis_2": rng.randint(0, 65535),
        "vis_3": rng.randint(0, 65535),
    }
    cap = {
        "ill": ill,
        "gated": False,
        "led": led,
        "dt": dt,
        "gain": rng.randint(0, 12),
        "atime": 29,
        "astep": 599,
        "raw": raw,
        "sat": False,
    }
    if ill == "vis":
        cap |= {"lux": 812.4, "cct": 5230.0, "cie_x": 0.338, "cie_y": 0.351}
    return cap


def data_message(
    dev: str, boot: int, run: int, seq: int, up: float, ts: int | None, rng: random.Random
) -> dict:
    return {
        "v": 3,
        "k": "data",
        "dev": dev,
        "fw": FW,
        "boot": boot,
        "run": run,
        "seq": seq,
        "up": round(up, 3),
        "ts": ts,
        "m": {
            "ds18b20": {"28ff641e8016043c": round(rng.uniform(15, 30), 4)},
            "dht22": {"t": round(rng.uniform(15, 30), 1), "rh": round(rng.random(), 3)},
            "tcs3448": [
                _capture(ill, i * 180, rng)
                for i, ill in enumerate(("dark", "nir", "blue", "vis"))
            ],
        },
    }


def encode(msg: dict) -> bytes:
    return json.dumps(msg, separators=(",", ":")).encode()


def data_stream(
    n: int, *, devices: int = 3, boot: int = 1, run: int = 1, seed: int = 1
) -> list[tuple[str, bytes]]:
    """``n`` data-Nachrichten, reihum über ``devices`` Picos verteilt: (Topic, Payload)."""
    rng = random.Random(seed)
    devs = device_ids(devices)
    t0 = int(time.time()) - n
    out = []
    for i in range(n):
        dev = devs[i % devices]
        seq = i // devices
        msg = data_message(dev, boot, run, seq, 10.0 + seq * 0.1, t0 + seq // 10, rng)
        out.append((f"thesis/{dev}/data", encode(msg)))
    return out
