"""Manifest: was der Simulator erzeugt hat und was dabei wirklich galt.

Die Picos melden ihre Wahrheit (Boot-Zeitpunkte, Drift, Synchronisationen, Messreihen,
Ausschalten); die gesendeten Nachrichten kommen aus :attr:`picosim.bus.Bus.sent`. Tests
vergleichen die Pipeline damit, die Auswertung kann ihre Zeitkorrektur daran messen.
"""

import json
from collections import Counter
from dataclasses import asdict, dataclass, field
from typing import Any

from picosim import topics
from picosim.bus import Sent
from picosim.clock import PicoClock


@dataclass
class BootTruth:
    boot: int
    reset_cause: str
    clock: PicoClock
    power_off_at: float | None = None


@dataclass
class RunTruth:
    run: int
    boot: int
    dur: int | None
    session: str | None
    cmd_id: str | None
    started_at: float
    n_data: int = 0
    ended_at: float | None = None
    end_reason: str | None = None
    """``duration``, ``manual``, ``error``; ``None``, wenn die Messreihe ohne
    Ende-Datensatz abbrach (Neustart, Ausschalten)."""


@dataclass
class DeviceTruth:
    dev: str
    name: str
    boots: list[BootTruth] = field(default_factory=list)
    runs: list[RunTruth] = field(default_factory=list)

    def run(self, run: int) -> RunTruth:
        return next(r for r in self.runs if r.run == run)


@dataclass
class Manifest:
    scenario: str
    seed: int
    start: float
    devices: dict[str, DeviceTruth] = field(default_factory=dict)
    sent: list[Sent] = field(default_factory=list)

    def device(self, dev: str, name: str) -> DeviceTruth:
        return self.devices.setdefault(dev, DeviceTruth(dev, name))

    def messages(
        self, kind: str | None = None, sender: str | None = None
    ) -> list[dict[str, Any]]:
        """Geparste JSON-Payloads, gefiltert nach ``k`` und Absender; ohne ``status``."""
        result = []
        for s in self.sent:
            if topics.kind_of(s.topic) == "status" or (sender and s.sender != sender):
                continue
            payload = json.loads(s.payload)
            if kind is None or payload["k"] == kind:
                result.append(payload)
        return result

    def counts(self) -> dict[str, int]:
        """Anzahl gesendeter Nachrichten je Topic-Name."""
        return dict(Counter(topics.kind_of(s.topic) or "?" for s in self.sent))

    def to_json(self) -> dict[str, Any]:
        return {
            "scenario": self.scenario,
            "seed": self.seed,
            "start": self.start,
            "counts": self.counts(),
            "devices": {
                dev: {
                    "name": d.name,
                    "boots": [
                        {
                            "boot": b.boot,
                            "reset_cause": b.reset_cause,
                            "boot_at": b.clock.boot_at,
                            "drift_ppm": b.clock.drift_ppm,
                            "power_off_at": b.power_off_at,
                            "syncs": [asdict(s) for s in b.clock.syncs],
                        }
                        for b in d.boots
                    ],
                    "runs": [asdict(r) for r in d.runs],
                }
                for dev, d in self.devices.items()
            },
        }
