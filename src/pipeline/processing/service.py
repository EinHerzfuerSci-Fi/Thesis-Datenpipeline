"""Der Dienst ``processor``: Verbindung, Sperre, Hauptschleife, Beenden
(docs/plan-processor.md 4.1, 6.1, 6.3).

Eine Runde holt einen Batch (Fenster bzw. Durchlauf), verarbeitet und schreibt ihn. War
er voll, folgt sofort die nächste Runde; sonst schließt der Dienst fertige SD-Importe ab
(``imports``) und wartet ``poll_s``.

Fehler:

- Verbindung weg (``OperationalError``, ``InterfaceError``): neu verbinden mit Backoff,
  Sperre neu holen, Cache leeren, Durchlauf (der Batch wird wiederholt).
- ``Halted`` (Stand-Zeile nicht schreibbar): CRITICAL, keine Batches mehr; der Prozess
  läuft weiter, bis SIGTERM kommt (6.3).
- alles andere (Schema, Rechte, Programmfehler): bis zu ``len(fatal_pauses_s)`` Versuche,
  dann Ende mit Exit 1.

Beim Stopp wird der laufende Batch zu Ende geführt; dauert er länger als
``stop_timeout_s``, bricht ein Wächter-Thread die laufende Abfrage ab (Rollback).
"""

import logging
import threading
import time
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta

import psycopg

from pipeline.common.config.pipeline import (
    DB_RECONNECT_MAX_S,
    DB_RECONNECT_MIN_S,
    PROCESSING_FATAL_RETRY_PAUSES_S,
    PROCESSING_LOCK_RETRY_S,
    PROCESSING_MAX_BATCH,
    PROCESSING_POLL_S,
    PROCESSING_STOP_TIMEOUT_S,
    PROCESSING_SWEEP_INTERVAL_S,
    PROCESSING_WINDOW_S,
)
from pipeline.common.log import Outage, exception_type_name
from pipeline.processing import metrics
from pipeline.processing.batch import DbStore, Halted, run_batch
from pipeline.processing.fetch import (
    SWEEP_START,
    Cursor,
    backlog_all,
    backlog_window,
    fetch_after,
    fetch_window,
    nothing_processed,
)
from pipeline.processing.imports import ImportCloser
from pipeline.processing.lock import try_lock
from pipeline.processing.state import Cache

log = logging.getLogger(__name__)

# Vorübergehend: Verbindung weg oder nicht nutzbar; neu verbinden und wiederholen.
TRANSIENT_ERRORS = (psycopg.OperationalError, psycopg.InterfaceError)


class ProcessorService:
    def __init__(
        self,
        connect: Callable[[], psycopg.Connection],
        *,
        stop: threading.Event,
        version: str,
        outage: Outage,
        max_batch: int = PROCESSING_MAX_BATCH,
        poll_s: float = PROCESSING_POLL_S,
        window_s: float = PROCESSING_WINDOW_S,
        sweep_interval_s: float = PROCESSING_SWEEP_INTERVAL_S,
        lock_retry_s: float = PROCESSING_LOCK_RETRY_S,
        stop_timeout_s: float = PROCESSING_STOP_TIMEOUT_S,
        fatal_pauses_s: Sequence[float] = PROCESSING_FATAL_RETRY_PAUSES_S,
        reconnect_min_s: float = DB_RECONNECT_MIN_S,
        reconnect_max_s: float = DB_RECONNECT_MAX_S,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._connect = connect
        self._stop = stop
        self._version = version
        self._outage = outage
        self._max_batch = max_batch
        self._poll_s = poll_s
        self._window = timedelta(seconds=window_s)
        self._sweep_interval_s = sweep_interval_s
        self._lock_retry_s = lock_retry_s
        self._stop_timeout_s = stop_timeout_s
        self._fatal_pauses_s = tuple(fatal_pauses_s)
        self._reconnect_min_s = reconnect_min_s
        self._reconnect_max_s = reconnect_max_s
        self._clock = clock

        self.cache = Cache()
        self.halted = False
        self.imports = ImportCloser()
        self.backlog = metrics.Backlog()
        self.rebuild_active = False
        self._conn: psycopg.Connection | None = None
        self._cursor: Cursor | None = None
        """Gesetzt, solange ein Durchlauf läuft."""
        self._sweep_started = 0.0
        self._sweep_count = 0
        self._last_sweep = 0.0
        self._fatal_attempt = 0
        self._running = threading.Event()

    # Schleife

    def run(self) -> int:
        """Bis zum Stopp-Signal verarbeiten; liefert den Exit-Code."""
        metrics.HALTED.set(0)
        metrics.REBUILD_ACTIVE.set(0)
        self._running.set()
        watchdog = threading.Thread(
            target=self._watch_stop, name="stop-watchdog", daemon=True
        )
        watchdog.start()
        try:
            return self._loop()
        finally:
            self._running.clear()
            self._close()

    def _loop(self) -> int:
        while not self._stop.is_set():
            if not self._ready():
                break
            try:
                full = self._round()
            except TRANSIENT_ERRORS as exc:
                if not self._stop.is_set():
                    self._outage.failed(exc)
                self._close()
                continue
            except Halted as exc:
                self._halt(exc)
                return 0
            except Exception as exc:
                if not self._retry_after(exc):
                    return 1
                continue
            self._fatal_attempt = 0
            if not full:
                self._stop.wait(self._poll_s)
        log.info("Dienst beendet")
        return 0

    def _round(self) -> bool:
        """Einen Batch abholen und verarbeiten; ``True``, wenn er voll war."""
        conn = self._conn
        assert conn is not None  # noqa: S101 (_ready stellt die Verbindung her)
        if (
            self._cursor is None
            and self._clock() - self._last_sweep >= self._sweep_interval_s
        ):
            self._start_sweep(conn, "periodisch")
        if self._cursor is not None:
            raws = fetch_after(conn, self._cursor, self._max_batch)
        else:
            raws = fetch_window(conn, self._window, self._max_batch)
        if raws:
            started = self._clock()
            outcomes = run_batch(DbStore(conn, self._version), raws, self.cache)
            metrics.BATCH_DURATION.observe(self._clock() - started)
            metrics.BATCH_MESSAGES.observe(len(raws))
            metrics.count(outcomes, datetime.now(UTC))
        if self._cursor is not None:
            self.backlog.processed(raws)
            self._sweep_count += len(raws)
            if raws:
                self._cursor = Cursor.after(raws[-1])
            if len(raws) < self._max_batch:
                self._end_sweep()
        full = len(raws) == self._max_batch
        if self._cursor is None:
            self.backlog.set(backlog_window(conn, self._window))
        if not full:
            # Rückstau abgebaut: fertige SD-Importe abschließen (P10).
            self.imports.run(conn)
        return full

    # Durchlauf

    def _start_sweep(self, conn: psycopg.Connection, reason: str) -> None:
        self.backlog.set(backlog_all(conn))
        self._cursor = SWEEP_START
        self._sweep_started = self._clock()
        self._sweep_count = 0
        log.info("Durchlauf begonnen", extra={"reason": reason})

    def _end_sweep(self) -> None:
        self._cursor = None
        self._last_sweep = self._clock()
        if self.rebuild_active:
            self.rebuild_active = False
            metrics.REBUILD_ACTIVE.set(0)
            log.info("Neuaufbau verarbeitet")
        log.info(
            "Durchlauf beendet",
            extra={
                "messages": self._sweep_count,
                "duration_s": round(self._last_sweep - self._sweep_started, 3),
            },
        )

    # Verbindung und Sperre

    def _ready(self) -> bool:
        """Verbindung mit Sperre; ``False``, wenn vorher das Stopp-Signal kam."""
        if self._conn is not None and not self._conn.closed:
            return True
        delay = self._reconnect_min_s
        waiting_logged = False
        while not self._stop.is_set():
            try:
                conn = self._connect()
            except TRANSIENT_ERRORS as exc:
                self._outage.failed(exc)
                self._stop.wait(delay)
                delay = min(delay * 2, self._reconnect_max_s)
                continue
            self._outage.recovered()
            try:
                while not try_lock(conn):
                    if not waiting_logged:
                        log.warning("Sperre belegt, ein anderer processor läuft; warte")
                        waiting_logged = True
                    if self._stop.wait(self._lock_retry_s):
                        conn.close()
                        return False
            except TRANSIENT_ERRORS as exc:
                self._outage.failed(exc)
                conn.close()
                continue
            if waiting_logged:
                log.info("Sperre erhalten")
            self._conn = conn
            # Neue Verbindung: Inzwischen kann ein Neuaufbau gelaufen sein (Befund 3.1).
            self.cache.clear()
            if nothing_processed(conn):
                # Nach einem Neuaufbau: Verzugs-Alarme schweigen bis zum Ende (O9).
                self.rebuild_active = True
                metrics.REBUILD_ACTIVE.set(1)
                log.info("Neuaufbau erkannt: raw_processing ist leer")
            self._start_sweep(conn, "Verbindung")
            return True
        return False

    def _close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None
        self._cursor = None

    # Fehler und Beenden

    def _retry_after(self, exc: Exception) -> bool:
        """Schema-, Rechte- oder Programmfehler: Pause und neuer Versuch; ``False`` nach
        dem letzten Versuch."""
        if self._fatal_attempt >= len(self._fatal_pauses_s):
            log.critical(
                "Verarbeitung dauerhaft gescheitert, Dienst beendet", exc_info=exc
            )
            return False
        log.error(
            "Verarbeitung gescheitert",
            exc_info=exc,
            extra={
                "attempt": self._fatal_attempt + 1,
                "error_type": exception_type_name(exc),
            },
        )
        pause = self._fatal_pauses_s[self._fatal_attempt]
        self._fatal_attempt += 1
        self._close()
        self._stop.wait(pause)
        return True

    def _halt(self, exc: Halted) -> None:
        """Bug statt Giftnachricht (ADR 0003, B5): anhalten, Sperre behalten, auf SIGTERM
        warten."""
        self.halted = True
        metrics.HALTED.set(1)
        log.critical(
            "Verarbeitung angehalten: Stand-Zeile nicht schreibbar",
            exc_info=exc.cause,
            extra={"raw_id": exc.raw.id},
        )
        self._stop.wait()
        log.info("Dienst beendet")

    def _watch_stop(self) -> None:
        """Nach dem Stopp-Signal höchstens ``stop_timeout_s`` auf den laufenden Batch
        warten, dann die Abfrage abbrechen."""
        self._stop.wait()
        if not self._running.wait(0) or self.halted:
            return
        deadline = self._clock() + self._stop_timeout_s
        while self._running.is_set() and self._clock() < deadline:
            time.sleep(0.05)
        conn = self._conn
        if self._running.is_set() and conn is not None and not conn.closed:
            log.warning("Frist beim Beenden abgelaufen, Batch abgebrochen")
            conn.cancel_safe(timeout=2)
