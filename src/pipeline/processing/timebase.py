"""Gerätezeit eines Datensatzes (ADR 0002, Zeit; architecture.md §4.2).

``ts`` gesetzt: ``ts_device = ts`` (ganze Sekunden), ``synced``. Sonst geschätzt aus dem
festen Anker des Boots: ``ts_device = ts_anchor + up``, ``estimated``. Der Anker ist
``ts_received - up`` der ersten verarbeiteten Nachricht des Boots und ändert sich nie;
gerechnet wird in ganzen Millisekunden, damit dieselbe Nachricht immer dieselbe Zeit
bekommt (Duplikaterkennung über ``ts_device`` im Schlüssel der Hypertables).
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

type Quality = Literal["synced", "estimated"]


@dataclass(frozen=True, slots=True)
class DeviceTime:
    ts_device: datetime
    ts_device_reported: datetime | None
    ts_quality: Quality
    uptime_ms: int


def uptime_ms(up: float) -> int:
    """``up`` (Sekunden, ms-Auflösung) als ganze Millisekunden."""
    return round(up * 1000)


def anchor(ts_received: datetime, up: float) -> datetime:
    """Geschätzte Wall-Clock-Zeit bei ``up = 0``."""
    return ts_received - timedelta(milliseconds=uptime_ms(up))


def device_time(ts: int | None, up: float, ts_anchor: datetime) -> DeviceTime:
    ms = uptime_ms(up)
    if ts is not None:
        reported = unix_seconds(ts)
        return DeviceTime(reported, reported, "synced", ms)
    return DeviceTime(ts_anchor + timedelta(milliseconds=ms), None, "estimated", ms)


def unix_seconds(value: float) -> datetime:
    """Unix-Sekunden (``ts`` vom Pico bzw. Laptop) als ``datetime`` in UTC."""
    return datetime.fromtimestamp(value, UTC)
