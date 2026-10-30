"""Abbildung eines ``data``-Datensatzes auf Zeilen von ``measurements`` und
``tcs_captures`` (ADR 0002). Nur so viel, wie der Benchmark braucht: synchronisierte
Zeit, Quelle ``mqtt``.
"""

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from datenspec.models import DataRecord

HEADER_COLS = (
    "device_id",
    "boot_id",
    "run_id",
    "seq",
    "source",
    "ts_device",
    "ts_device_reported",
    "ts_quality",
    "uptime_ms",
    "ts_received",
)
HEADER_TYPES = (
    "text",
    "int4",
    "int4",
    "int4",
    "text",
    "timestamptz",
    "timestamptz",
    "text",
    "int8",
    "timestamptz",
)

RAW_COLS = (
    "ts_received",
    "source",
    "topic",
    "device_id",
    "mqtt_dup",
    "mqtt_retained",
    "payload",
    "parse_error",
)
RAW_TYPES = ("timestamptz", "text", "text", "text", "bool", "bool", "text", "text")

MEAS_COLS = (*HEADER_COLS, "dht22_t_c", "dht22_rh", "ds18b20_t_c")
MEAS_TYPES = (*HEADER_TYPES, "float8", "float8", "float8")

_RAW_KEYS = (
    "f1",
    "f2",
    "f3",
    "f4",
    "f5",
    "f6",
    "f7",
    "f8",
    "fz",
    "fy",
    "fxl",
    "nir",
    "vis",
    "vis_2",
    "vis_3",
)
TCS_COLS = (
    *HEADER_COLS,
    "capture_idx",
    "ill",
    "gated",
    "led_nir",
    "led_blue",
    "led_vis",
    "dt_ms",
    "gain",
    "atime",
    "astep",
    *_RAW_KEYS,
    "sat",
    "lux",
    "cct",
    "cie_x",
    "cie_y",
)
TCS_TYPES = (
    *HEADER_TYPES,
    "int2",
    "text",
    "bool",
    "float8",
    "float8",
    "float8",
    "int4",
    "int2",
    "int2",
    "int4",
    *(["int4"] * len(_RAW_KEYS)),
    "bool",
    "float8",
    "float8",
    "float8",
    "float8",
)


@dataclass
class Rows:
    """Zeilen eines Batches, je Zieltabelle."""

    raw: list[tuple] = field(default_factory=list)
    meas: list[tuple] = field(default_factory=list)
    tcs: list[tuple] = field(default_factory=list)

    def __len__(self) -> int:
        return len(self.raw)

    def extend(self, other: Rows) -> None:
        self.raw += other.raw
        self.meas += other.meas
        self.tcs += other.tcs


def raw_row(
    topic: str,
    payload: bytes,
    ts_received: datetime,
    *,
    dup: bool = False,
    retained: bool = False,
    device_id: str | None = None,
    parse_error: str | None = None,
) -> tuple:
    return (
        ts_received,
        "mqtt",
        topic,
        device_id,
        dup,
        retained,
        payload.decode(errors="replace").replace("\x00", ""),
        parse_error,
    )


def data_rows(rec: DataRecord, ts_received: datetime, anchor: datetime) -> Rows:
    if rec.timestamp is not None:
        reported = datetime.fromtimestamp(rec.timestamp, UTC)
        ts_device, quality = reported, "synced"
    else:
        reported, quality = None, "estimated"
        ts_device = anchor + timedelta(seconds=rec.uptime)
    header = (
        rec.device_id,
        rec.boot,
        rec.run,
        rec.seq,
        "mqtt",
        ts_device,
        reported,
        quality,
        round(rec.uptime * 1000),
        ts_received,
    )
    m = rec.measurements
    ds = next(iter(m.ds18b20.values())) if m.ds18b20 else None
    dht_t = m.dht22.temperature if m.dht22 else None
    dht_rh = m.dht22.relative_humidity if m.dht22 else None
    out = Rows(meas=[(*header, dht_t, dht_rh, ds)])
    for idx, c in enumerate(m.tcs3448 or ()):
        raw = c.raw
        out.tcs.append(
            (
                *header,
                idx,
                c.illumination,
                c.gated,
                c.led.nir,
                c.led.blue,
                c.led.vis,
                c.dt,
                c.gain,
                c.atime,
                c.astep,
                *(getattr(raw, k) for k in _RAW_KEYS),
                c.saturated,
                c.lux,
                c.cct,
                c.cie_x,
                c.cie_y,
            )
        )
    return out
