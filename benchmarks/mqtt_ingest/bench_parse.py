"""CPU-Kosten pro Nachricht: JSON dekodieren, mit Pydantic validieren, auf Zeilen abbilden.

Aufruf: ``python bench_parse.py [--n 20000]``
"""

import argparse
import json
import statistics
import time
from collections.abc import Callable
from datetime import UTC, datetime

import msgspec
import orjson
from datenspec.models import record_adapter
from payloads import data_stream
from rows import data_rows


def _bench(fn: Callable[[bytes], object], payloads: list[bytes], repeat: int) -> float:
    """Median über ``repeat`` Durchläufe, in µs pro Nachricht."""
    times = []
    for _ in range(repeat):
        t0 = time.perf_counter()
        for p in payloads:
            fn(p)
        times.append((time.perf_counter() - t0) / len(payloads) * 1e6)
    return statistics.median(times)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=20_000)
    ap.add_argument("--repeat", type=int, default=5)
    args = ap.parse_args()

    payloads = [p for _, p in data_stream(args.n)]
    now = datetime.now(UTC)
    size = statistics.mean(map(len, payloads))

    cases: dict[str, Callable[[bytes], object]] = {
        "json.loads (stdlib)": json.loads,
        "orjson.loads": orjson.loads,
        "msgspec.json.decode (untypisiert)": msgspec.json.decode,
        "pydantic validate_json (datenspec)": record_adapter.validate_json,
        "pydantic validate_python(orjson.loads)": lambda p: (
            record_adapter.validate_python(orjson.loads(p))
        ),
        "validate_json + Zeilen abbilden": lambda p: data_rows(
            record_adapter.validate_json(p), now, now
        ),
    }
    print(f"{args.n} data-Nachrichten, mittlere Größe {size:.0f} B\n")
    print(f"{'Variante':42} {'µs/Nachricht':>12} {'max. Nachr./s':>14}")
    for name, fn in cases.items():
        us = _bench(fn, payloads, args.repeat)
        print(f"{name:42} {us:12.1f} {1e6 / us:14,.0f}")


if __name__ == "__main__":
    main()
