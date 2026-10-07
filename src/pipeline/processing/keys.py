"""Schlüssel eines Datensatzes für die Duplikaterkennung (docs/plan-processor.md, 5.5).

- ``data``: ``(device_id, run_id, seq, source)``, Bereich: die Messreihe
- übrige Pico-Typen außer ``status``: ``(device_id, boot_id, kind, seq, source)``,
  Bereich: der Boot
- Laptop (``cmd``, ``session``, ``annotation``, ``tag``): ``(kind, record_uuid)``, immer
  ``mqtt``, ohne Bereich

Der Bereich liefert über ``created_at`` des Boots bzw. der Messreihe die Untergrenze für
``ts_received``, mit der TimescaleDB alte Chunks ausschließt (P7).
"""

from dataclasses import dataclass

from pipeline.processing.rows import Source


@dataclass(frozen=True, slots=True)
class BootRef:
    device_id: str
    boot_id: int


@dataclass(frozen=True, slots=True)
class RunRef:
    device_id: str
    run_id: int


@dataclass(frozen=True, slots=True)
class DataKey:
    device_id: str
    run_id: int
    seq: int
    source: Source

    @property
    def scope(self) -> RunRef:
        return RunRef(self.device_id, self.run_id)


@dataclass(frozen=True, slots=True)
class BootKey:
    device_id: str
    boot_id: int
    kind: str
    seq: int
    source: Source

    @property
    def scope(self) -> BootRef:
        return BootRef(self.device_id, self.boot_id)


@dataclass(frozen=True, slots=True)
class UuidKey:
    kind: str
    record_uuid: str

    @property
    def scope(self) -> None:
        return None


type RecordKey = DataKey | BootKey | UuidKey
