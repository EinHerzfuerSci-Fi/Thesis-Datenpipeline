"""Gemeinsame Bausteine der Abbildung: Änderungen einer Nachricht (``Tx``) und der Kopf
eines Pico-Datensatzes (docs/plan-processor.md 5.2)."""

from typing import Any, Literal

from datenspec.models import RecordHeader

from pipeline.processing.keys import BootRef, RunRef, UuidKey
from pipeline.processing.parse import Parsed
from pipeline.processing.rows import Outcome, Result
from pipeline.processing.state import (
    BootState,
    Effects,
    FirstOf,
    Overlay,
    Row,
    RunEvent,
    RunState,
    RunStateName,
    SessionState,
)
from pipeline.processing.timebase import DeviceTime, anchor, device_time


class Tx:
    """Änderungen einer Nachricht; liest eigene Änderungen vor dem ``Overlay``."""

    def __init__(self, overlay: Overlay, parsed: Parsed) -> None:
        self.overlay = overlay
        self.parsed = parsed
        self.row = parsed.row
        self._effects = Effects(parsed.outcome())
        self._boots: dict[BootRef, BootState] = {}
        self._runs: dict[RunRef, RunState] = {}
        self._sessions: dict[str, SessionState] = {}

    # Lesen

    def boot(self, ref: BootRef) -> BootState | None:
        return self._boots.get(ref) or self.overlay.boot(ref)

    def run(self, ref: RunRef) -> RunState | None:
        return self._runs.get(ref) or self.overlay.run(ref)

    def session(self, session_id: str) -> SessionState | None:
        return self._sessions.get(session_id) or self.overlay.session(session_id)

    # Ändern

    def ensure_device(self, device_id: str) -> None:
        if not self.overlay.device_known(device_id):
            self._effects.devices.setdefault(device_id, self.row.ts_received)

    def ensure_session(self, session_id: str | None) -> None:
        """Unbekannte Session → Platzhalter, bis die ``session``-Nachricht kommt."""
        if session_id is not None and self.session(session_id) is None:
            self.put_session(SessionState(session_id, self.row.ts_received))

    def put_boot(self, boot: BootState) -> None:
        self._boots[boot.ref] = boot

    def put_run(self, run: RunState) -> None:
        self._runs[run.ref] = run

    def put_session(self, session: SessionState) -> None:
        self._sessions[session.session_id] = session

    def add_row(self, table: str, values: dict[str, Any]) -> None:
        self._effects.rows.append(Row(table, values))

    def add_event(
        self,
        run: RunState,
        old_state: RunStateName | None,
        trigger: Literal["run_start", "run_end"],
        detail: str | None,
    ) -> None:
        self._effects.events.append(
            RunEvent(
                run.device_id,
                run.run_id,
                self.row.ts_received,
                old_state,
                run.state,
                trigger,
                self.row.source,
                detail,
            )
        )

    # Ergebnis

    def done(self) -> Effects:
        self._effects.boots = list(self._boots.values())
        self._effects.runs = list(self._runs.values())
        self._effects.sessions = list(self._sessions.values())
        return self._effects

    def fail(self, code: str, error: str) -> Effects:
        """``error``/``mapping``; alle Änderungen dieser Nachricht verfallen."""
        return Effects(self.parsed.outcome().failed("mapping", code, error))

    def only(
        self,
        result: Result,
        *,
        duplicate_of: int | None = None,
        first_of: FirstOf | UuidKey | None = None,
    ) -> Effects:
        """Nur die Stand-Zeile (``superseded``, ``conflict``); keine Änderungen."""
        outcome: Outcome = self.parsed.outcome().with_result(result, duplicate_of)
        return Effects(outcome, first_of=first_of if duplicate_of is None else None)


def pico_header(tx: Tx, record: RecordHeader) -> tuple[BootState, DeviceTime] | Effects:
    """Gerät, Boot (Platzhalter mit Anker), Gerätezeit und Messreihe (Platzhalter) eines
    Pico-Datensatzes; ``Effects`` mit ``error``, wenn ``run`` zu einem anderen Boot gehört."""
    tx.ensure_device(record.device_id)
    boot = ensure_boot(tx, record)
    time = device_time(record.timestamp, record.uptime, boot.ts_anchor)
    if record.run is not None:
        failed = ensure_run(tx, record.device_id, record.run, record.boot)
        if failed is not None:
            return failed
    return boot, time


def ensure_boot(tx: Tx, record: RecordHeader) -> BootState:
    ref = BootRef(record.device_id, record.boot)
    boot = tx.boot(ref)
    if boot is None:
        received = tx.row.ts_received
        boot = BootState(
            record.device_id, record.boot, received, anchor(received, record.uptime)
        )
        tx.put_boot(boot)
    return boot


def ensure_run(tx: Tx, device_id: str, run_id: int, boot_id: int) -> Effects | None:
    """Unbekannte Messreihe → Platzhalter; bekannte aus einem anderen Boot → Fehler (P12)."""
    run = tx.run(RunRef(device_id, run_id))
    if run is None:
        tx.put_run(RunState(device_id, run_id, boot_id, tx.row.ts_received))
        return None
    if run.boot_id != boot_id:
        return run_boot_mismatch(tx, run, boot_id)
    return None


def run_boot_mismatch(tx: Tx, run: RunState, boot_id: int) -> Effects:
    return tx.fail(
        "run_boot_mismatch",
        f"Messreihe {run.run_id} gehört zu Boot {run.boot_id}, der Datensatz zu Boot {boot_id}",
    )


def head(tx: Tx, record: RecordHeader, time: DeviceTime) -> dict[str, Any]:
    """Kopfspalten der Pico-Tabellen (ADR 0002)."""
    return {
        "device_id": record.device_id,
        "boot_id": record.boot,
        "run_id": record.run,
        "seq": record.seq,
        "source": tx.row.source,
        "ts_device": time.ts_device,
        "ts_device_reported": time.ts_device_reported,
        "ts_quality": time.ts_quality,
        "uptime_ms": time.uptime_ms,
        "ts_received": tx.row.ts_received,
    }
