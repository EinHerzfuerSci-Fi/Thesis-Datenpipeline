"""Signalmodelle der Sensoren: DHT22, DS18B20, TCS3448.

Die Werte sind erfunden, aber plausibel und immer innerhalb der Schema-Grenzen. Rauschen
kommt aus dem ``random.Random`` des Picos, damit gleiche Seeds gleiche Werte ergeben.
"""

import math
import random
from dataclasses import dataclass, field
from typing import Any

ILLUMINATIONS = ("dark", "nir", "blue", "vis")
LED_IDS = ("nir", "blue", "vis")
LED_PEAK_NM: dict[str, int | None] = {"nir": 850, "blue": 450, "vis": None}

TCS_CHANNELS = (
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
)

# Relative Empfindlichkeit der Kanäle je Beleuchtung (0…1), grob nach den Peaks der LEDs.
_RESPONSE: dict[str, dict[str, float]] = {
    "dark": dict.fromkeys(TCS_CHANNELS, 0.0),
    "nir": {
        **dict.fromkeys(TCS_CHANNELS, 0.02),
        "f8": 0.25,
        "nir": 1.0,
        "fxl": 0.1,
        "vis": 0.05,
    },
    "blue": {
        **dict.fromkeys(TCS_CHANNELS, 0.05),
        "f1": 0.35,
        "f2": 0.8,
        "f3": 1.0,
        "f4": 0.45,
        "fz": 0.9,
        "fy": 0.15,
        "vis": 0.6,
    },
    "vis": {
        **dict.fromkeys(TCS_CHANNELS, 0.55),
        "f1": 0.2,
        "f8": 0.35,
        "fz": 0.7,
        "fy": 0.9,
        "fxl": 0.75,
        "nir": 0.15,
        "vis": 1.0,
    },
}

_DARK_COUNTS = 40.0
# Counts bei Empfindlichkeit 1, Duty 1 und Verstärkungsfaktor 1; ergibt bei Gain-Index 9
# (Faktor 256) und Duty 0,5 etwa 8.000 Counts, deutlich unter Vollausschlag.
_COUNTS_PER_UNIT = 62.5
# Lichtausbeute der LEDs sinkt mit der Temperatur (Anteil pro °C über 25 °C).
_LED_TEMP_COEFF = 0.005


@dataclass
class Environment:
    """Umgebung eines Picos: Lufttemperatur und Feuchte als langsame Schwingung."""

    base_t: float = 22.0
    """Mittlere Lufttemperatur in °C."""
    base_rh: float = 0.45
    """Mittlere relative Feuchte als Anteil."""
    amplitude_t: float = 1.0
    amplitude_rh: float = 0.03
    period_s: float = 3600.0
    phase: float = 0.0

    def temperature(self, t: float) -> float:
        return self.base_t + self.amplitude_t * math.sin(self._angle(t))

    def humidity(self, t: float) -> float:
        return self.base_rh - self.amplitude_rh * math.sin(self._angle(t))

    def _angle(self, t: float) -> float:
        return 2 * math.pi * t / self.period_s + self.phase


@dataclass(frozen=True)
class Capture:
    """Ablauf eines TCS3448-Zyklus; ``cfg.capture`` im run-Start (Spec 0.4.0)."""

    sequence: tuple[str, ...] = ILLUMINATIONS
    settle_ms: int = 5
    on_ms: int = 50
    gain_mode: str = "fixed"
    """``cfg.capture.gain_control.mode`` (Spec 0.5.0): ``fixed``, ``ams`` oder ``dark``."""
    gain_stages: tuple[int, ...] | None = None
    """Gain-Indizes, aus denen die Regelung wählt; ``None`` genau bei ``fixed``."""

    @property
    def regulated(self) -> bool:
        return self.gain_mode != "fixed"


@dataclass(frozen=True)
class SensorConfig:
    """Bestückung und Einstellungen; landet unverändert in ``info``."""

    dht22: bool = True
    ds18b20: bool = True
    tcs3448: bool = True
    ds18b20_resolution_bits: int = 12
    gain: int = 9
    """Gain-Index bei ``gain_control.mode = fixed``."""
    atime: int = 29
    astep: int = 599
    led_duty: float = 0.5
    smux_mode: int = 0

    @property
    def full_scale(self) -> int:
        return min(65535, (self.atime + 1) * (self.astep + 1))


@dataclass
class Sensors:
    config: SensorConfig
    environment: Environment
    rng: random.Random
    rom: str
    """ROM-ID des DS18B20, Schlüssel in ``m.ds18b20``."""
    failed: set[str] = field(default_factory=set)
    """Sensoren, die gerade nicht antworten (``dht22``, ``ds18b20``, ``tcs3448``)."""
    power_on_reading: bool = False
    """Nächster DS18B20-Wert ist der Einschaltwert 85,0 °C."""

    def measure(self, t: float, capture: Capture) -> dict[str, Any]:
        """Messwerte ``m`` eines Messzyklus zur wahren Zeit ``t``; ``capture`` aus dem
        Profil der Messreihe."""
        air = self.environment.temperature(t)
        return {
            "ds18b20": self._ds18b20(air),
            "dht22": self._dht22(t, air),
            "tcs3448": self._tcs3448(air, capture),
        }

    def _responds(self, sensor: str) -> bool:
        return getattr(self.config, sensor) and sensor not in self.failed

    def dht22(self, t: float) -> dict[str, float | None] | None:
        """Nur der DHT22, für die Alarmprüfung außerhalb von Messreihen."""
        return self._dht22(t, self.environment.temperature(t))

    def _dht22(self, t: float, air: float) -> dict[str, float | None] | None:
        if not self._responds("dht22"):
            return None
        temp = round(_clamp(air + self.rng.gauss(0, 0.1), -40.0, 80.0), 1)
        rh = self.environment.humidity(t) + self.rng.gauss(0, 0.005)
        return {"t": temp, "rh": round(_clamp(rh, 0.0, 1.0), 3)}

    def _ds18b20(self, air: float) -> dict[str, float | None] | None:
        if not self._responds("ds18b20"):
            return None
        if self.power_on_reading:
            self.power_on_reading = False
            return {self.rom: 85.0}
        step = 2.0 ** -(self.config.ds18b20_resolution_bits - 8)
        value = _clamp(air + 0.3 + self.rng.gauss(0, 0.03), -55.0, 125.0)
        return {self.rom: round(value / step) * step}

    def _tcs3448(self, air: float, capture: Capture) -> list[dict[str, Any]] | None:
        if not self._responds("tcs3448"):
            return None
        cfg = self.config
        led_output = 1.0 - _LED_TEMP_COEFF * (air - 25.0)
        captures = []
        for idx, ill in enumerate(capture.sequence):
            duty = {led: (cfg.led_duty if led == ill else 0.0) for led in LED_IDS}
            unit = duty.get(ill, 0.0) * led_output * _COUNTS_PER_UNIT
            gain = self._gain(capture, unit * max(_RESPONSE[ill].values()))
            light = unit * _gain_factor(gain)
            raw = {
                ch: self._count(_DARK_COUNTS + resp * light, cfg.full_scale)
                for ch, resp in _RESPONSE[ill].items()
            }
            captures.append(
                {
                    "ill": ill,
                    "led": duty,
                    "dt": idx * (capture.settle_ms + capture.on_ms) + capture.settle_ms,
                    "gain": gain,
                    "atime": cfg.atime,
                    "astep": cfg.astep,
                    "raw": raw,
                    "sat": any(v >= cfg.full_scale for v in raw.values()),
                    "lux": None,
                    "cct": None,
                    "cie_x": None,
                    "cie_y": None,
                }
            )
        return captures

    def _gain(self, capture: Capture, peak_per_gain: float) -> int:
        """Gain-Index einer Aufnahme. Geregelt: die höchste Stufe, bei der der stärkste
        Kanal unter 80 % des Vollausschlags bleibt, sonst die niedrigste. Vereinfacht für
        ``ams`` und ``dark`` gleich; der Simulator kennt das Licht schon vorher."""
        if not capture.regulated or capture.gain_stages is None:
            return self.config.gain
        limit = 0.8 * self.config.full_scale
        fitting = [
            g
            for g in capture.gain_stages
            if _DARK_COUNTS + peak_per_gain * _gain_factor(g) <= limit
        ]
        return max(fitting, default=capture.gain_stages[0])

    def _count(self, mean: float, full_scale: int) -> int:
        noisy = mean * (1.0 + self.rng.gauss(0, 0.01)) + self.rng.gauss(0, 3.0)
        return int(_clamp(round(noisy), 0, full_scale))


def _clamp[T: (int, float)](value: T, low: T, high: T) -> T:
    return max(low, min(high, value))


def _gain_factor(gain: int) -> float:
    """Verstärkung des TCS3448-Gain-Index 0..12: 0,5 bis 2048."""
    return 0.5 * 2.0**gain
