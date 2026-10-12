"""Bekannte Geräte, Boots, Messreihen und Sessions (Cache, ADR 0006 I8) und die
Änderungen eines Batches (``Overlay``), docs/plan-processor.md 3.1, 5.2 bis 5.4.

Der Cache gilt nur zusammen mit der Sperre (P6): Nach jedem Neuverbinden wird er geleert,
vor jedem Batch lädt die Verarbeitung fehlende Einträge aus der DB nach. Fehlt ein
Schlüssel danach im Cache, gibt es die Zeile nicht.

Die Abbildung einer Nachricht liest über ``Overlay`` (Cache + Änderungen des Batches) und
liefert ``Effects``. Nur wenn die Nachricht nicht scheitert, übernimmt ``Overlay.apply`` sie;
erst nach dem Commit übernimmt ``Overlay.commit`` alles in den Cache. So hinterlässt eine
fehlerhafte Nachricht nichts, und ein zurückgerollter Batch verändert den Cache nicht.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from pipeline.processing.keys import BootRef, RunRef, UuidKey
from pipeline.processing.rows import Outcome, Source

type RunStateName = Literal["running", "finished"]


@dataclass(frozen=True, slots=True)
class BootState:
    """Zeile in ``boots``; ``info`` sind die Spalten aus der ``info``-Nachricht."""

    device_id: str
    boot_id: int
    created_at: datetime
    ts_anchor: datetime
    is_placeholder: bool = True
    info: Mapping[str, Any] | None = None
    info_raw_id: int | None = None
    """``raw_messages.id`` der füllenden ``info``; nur bekannt, wenn sie in diesem
    Prozess verarbeitet wurde (sonst sucht die Verarbeitung sie, O5)."""

    @property
    def ref(self) -> BootRef:
        return BootRef(self.device_id, self.boot_id)

    @property
    def ds18b20_rom(self) -> str | None:
        return None if self.info is None else self.info.get("ds18b20_rom")

    @property
    def info_source(self) -> Source | None:
        return None if self.info is None else self.info["source"]


@dataclass(frozen=True, slots=True)
class RunState:
    """Zeile in ``runs``; ``start`` und ``end`` sind die Spalten aus Start bzw. Ende."""

    device_id: str
    run_id: int
    boot_id: int
    created_at: datetime
    is_placeholder: bool = True
    state: RunStateName = "running"
    start: Mapping[str, Any] | None = None
    end: Mapping[str, Any] | None = None
    start_source: Source | None = None
    end_source: Source | None = None
    start_raw_id: int | None = None
    end_raw_id: int | None = None

    @property
    def ref(self) -> RunRef:
        return RunRef(self.device_id, self.run_id)


@dataclass(frozen=True, slots=True)
class SessionState:
    """Zeile in ``sessions``; ``fields`` sind Titel, Art und ``created_at``."""

    session_id: str
    ts_received: datetime
    is_placeholder: bool = True
    fields: Mapping[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class RunEvent:
    """Zeile in ``run_events``."""

    device_id: str
    run_id: int
    ts: datetime
    old_state: RunStateName | None
    new_state: RunStateName
    trigger: Literal["run_start", "run_end", "sd_import"]
    source: Source
    detail: str | None = None


@dataclass(frozen=True, slots=True)
class Row:
    """Eine Zeile für eine Datentabelle (``measurements``, ``logs``, …)."""

    table: str
    values: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class FirstOf:
    """Füllende Nachricht derselben Quelle, deren ``raw_id`` ``duplicate_of`` werden soll
    (zweite ``info`` bzw. zweiter Start oder zweites Ende mit anderer ``seq``, O5).
    ``seq = None``: über ``(device_id, boot_id, kind, source)`` suchen (``info``)."""

    device_id: str
    boot_id: int
    kind: str
    source: Source
    seq: int | None = None


@dataclass(slots=True)
class Effects:
    """Was eine Nachricht bewirkt. Bei ``outcome.result != 'ok'`` nur die Stand-Zeile."""

    outcome: Outcome
    devices: dict[str, datetime] = field(default_factory=dict)
    """Neue Geräte mit ``first_seen``."""
    boots: list[BootState] = field(default_factory=list)
    runs: list[RunState] = field(default_factory=list)
    sessions: list[SessionState] = field(default_factory=list)
    events: list[RunEvent] = field(default_factory=list)
    rows: list[Row] = field(default_factory=list)
    first_of: FirstOf | UuidKey | None = None
    """Noch aufzulösendes ``duplicate_of`` (nur bei ``conflict``)."""


@dataclass
class Cache:
    """Was in der DB steht, soweit bekannt (nur ein Schreiber, P6)."""

    devices: set[str] = field(default_factory=set)
    boots: dict[BootRef, BootState] = field(default_factory=dict)
    runs: dict[RunRef, RunState] = field(default_factory=dict)
    sessions: dict[str, SessionState] = field(default_factory=dict)

    def clear(self) -> None:
        self.devices.clear()
        self.boots.clear()
        self.runs.clear()
        self.sessions.clear()


@dataclass
class Overlay:
    """Cache plus die Änderungen eines Batches; merkt sich, welche Zeilen neu sind."""

    cache: Cache
    devices: dict[str, datetime] = field(default_factory=dict)
    boots: dict[BootRef, BootState] = field(default_factory=dict)
    runs: dict[RunRef, RunState] = field(default_factory=dict)
    sessions: dict[str, SessionState] = field(default_factory=dict)
    new_boots: set[BootRef] = field(default_factory=set)
    new_runs: set[RunRef] = field(default_factory=set)
    new_sessions: set[str] = field(default_factory=set)
    events: list[RunEvent] = field(default_factory=list)
    rows: list[Row] = field(default_factory=list)

    def device_known(self, device_id: str) -> bool:
        return device_id in self.devices or device_id in self.cache.devices

    def boot(self, ref: BootRef) -> BootState | None:
        return self.boots.get(ref) or self.cache.boots.get(ref)

    def run(self, ref: RunRef) -> RunState | None:
        return self.runs.get(ref) or self.cache.runs.get(ref)

    def session(self, session_id: str) -> SessionState | None:
        return self.sessions.get(session_id) or self.cache.sessions.get(session_id)

    def apply(self, effects: Effects) -> None:
        """Wirkungen einer erfolgreich abgebildeten Nachricht übernehmen."""
        for device_id, first_seen in effects.devices.items():
            self.devices.setdefault(device_id, first_seen)
        for boot in effects.boots:
            if self.boot(boot.ref) is None:
                self.new_boots.add(boot.ref)
            self.boots[boot.ref] = boot
        for run in effects.runs:
            if self.run(run.ref) is None:
                self.new_runs.add(run.ref)
            self.runs[run.ref] = run
        for session in effects.sessions:
            if self.session(session.session_id) is None:
                self.new_sessions.add(session.session_id)
            self.sessions[session.session_id] = session
        self.events.extend(effects.events)
        self.rows.extend(effects.rows)

    def commit(self) -> None:
        """Nach dem Commit: Änderungen in den Cache übernehmen."""
        self.cache.devices.update(self.devices)
        self.cache.boots.update(self.boots)
        self.cache.runs.update(self.runs)
        self.cache.sessions.update(self.sessions)
