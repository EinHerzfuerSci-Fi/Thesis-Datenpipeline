"""Manifest: was der Simulator erzeugt hat und was dabei wirklich galt.

Die Picos melden ihre Wahrheit (Boot-Zeitpunkte, Drift, Synchronisationen, Messreihen,
Ausschalten); die gesendeten Nachrichten kommen aus :attr:`picosim.bus.Bus.sent`. Tests
vergleichen die Pipeline damit, die Auswertung kann ihre Zeitkorrektur daran messen.

Mit Störungen (:mod:`picosim.faults`) unterscheiden sich ``generated`` (was Picos und
Laptop erzeugt haben) und ``sent`` (was beim Broker ankam, jeweils mit erwartetem
Ergebnis); ``lost`` sind erzeugte Nachrichten, die nie gesendet wurden, ``faults`` die
Störungen, die gegriffen haben.
"""

import json
from collections import Counter
from collections.abc import Iterable
from dataclasses import asdict, dataclass, field
from typing import TYPE_CHECKING, Any

from picosim import topics
from picosim.bus import Sent
from picosim.clock import PicoClock

if TYPE_CHECKING:
    from picosim.sd import SdFile


@dataclass(frozen=True)
class FaultEvent:
    """Eine Störung hat gegriffen."""

    t: float
    sender: str
    fault: str
    detail: str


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
    profile: str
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
    generated: list[Sent] = field(default_factory=list)
    lost: list[Sent] = field(default_factory=list)
    faults: list[FaultEvent] = field(default_factory=list)
    sd_files: list[SdFile] = field(default_factory=list)
    """SD-Dateien mit erwartetem Ergebnis je Zeile und Import-Status (ADR 0012, F)."""

    def device(self, dev: str, name: str) -> DeviceTruth:
        return self.devices.setdefault(dev, DeviceTruth(dev, name))

    def fault(self, t: float, sender: str, fault: str, detail: str) -> None:
        self.faults.append(FaultEvent(t, sender, fault, detail))

    def messages(
        self, kind: str | None = None, sender: str | None = None, *, sent: bool = False
    ) -> list[dict[str, Any]]:
        """Geparste JSON-Payloads, gefiltert nach ``k`` und Absender; ohne ``status``.

        Standard sind die erzeugten Nachrichten (vor den Störungen); mit ``sent = True`` die
        gesendeten, ohne solche, die sich nicht als JSON-Objekt lesen lassen.
        """
        return [
            payload
            for s in (self.sent if sent else self.generated)
            if (payload := _payload(s, kind, sender)) is not None
        ]

    def retained_last(self) -> dict[str, Sent]:
        """Letzte retained Nachricht je Topic (inkl. Last Will): Das stellt der Broker beim
        nächsten Abonnieren erneut zu."""
        return {s.topic: s for s in self.sent if s.retain}

    def expected(self) -> dict[str, int]:
        """Anzahl gesendeter Nachrichten je erwartetem Ergebnis (``result`` bzw.
        ``result/stage``)."""
        return dict(Counter(_label(s) for s in self.sent))

    def counts(self) -> dict[str, int]:
        """Anzahl gesendeter Nachrichten je Topic-Name."""
        return dict(Counter(topics.kind_of(s.topic) or "?" for s in self.sent))

    def to_json(self) -> dict[str, Any]:
        return {
            "scenario": self.scenario,
            "seed": self.seed,
            "start": self.start,
            "counts": self.counts(),
            "expected": self.expected(),
            "lost": dict(Counter(topics.kind_of(s.topic) or "?" for s in self.lost)),
            "faults": [asdict(f) for f in self.faults],
            "sd_files": [f.to_json() for f in self.sd_files],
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


def _payload(s: Sent, kind: str | None, sender: str | None) -> dict[str, Any] | None:
    if topics.kind_of(s.topic) == "status" or (sender and s.sender != sender):
        return None
    try:
        payload = json.loads(s.payload)
    except ValueError:
        return None
    if not isinstance(payload, dict) or (kind is not None and payload.get("k") != kind):
        return None
    return payload


def _label(s: Sent) -> str:
    e = s.expect
    return e.result if e.stage is None else f"{e.result}/{e.stage}"


def keys(messages: Iterable[dict[str, Any]]) -> list[tuple[Any, ...]]:
    """Schlüssel wie in ``raw_processing``: ``(dev, run, seq)`` für ``data``,
    ``(dev, boot, k, seq)`` für die übrigen Pico-Typen, ``(k, id)`` für den Laptop."""
    result = []
    for m in messages:
        if m["k"] == "data":
            result.append((m["dev"], m["run"], m["seq"]))
        elif "seq" in m:
            result.append((m["dev"], m["boot"], m["k"], m["seq"]))
        else:
            result.append((m["k"], m["id"]))
    return result
