"""Der Dienst ``sd-importer``: Inbox überwachen, Dateien importieren, geordnet beenden
(plan-sd-import.md 4.2, 6).

Ein Worker (der Haupt-Thread) nimmt fällige Pfade aus der Warteliste der Inbox, wartet
den Stillstand ab (B2) und ruft ``import_file``. Fehler:

- DB weg (``OperationalError``, ``InterfaceError``): neu verbinden mit Backoff, dieselbe
  Datei erneut; die Archivdatei bleibt und wird wiederverwendet
- Datei nicht lesbar, Archivieren gescheitert, Ersatzzeile abgelehnt: ERROR einmal je
  Datei und Prozesslauf, Datei bleibt liegen, neuer Versuch im nächsten Scan
- alles andere (Schema, Rechte, Programmfehler): bis zu ``len(fatal_pauses_s)`` Versuche,
  dann CRITICAL und Ende mit Exit 1

Beim Stopp wird der laufende Import zu Ende geführt; dauert er länger als
``stop_timeout_s``, bricht ein Wächter-Thread die laufende Abfrage ab (Rollback, die
Datei bleibt in der Inbox).
"""

import logging
import threading
import time
from collections.abc import Callable, Sequence
from pathlib import Path

import psycopg

from pipeline.common.config.pipeline import (
    DB_RECONNECT_MAX_S,
    DB_RECONNECT_MIN_S,
    SD_FATAL_RETRY_PAUSES_S,
    SD_POLL_S,
    SD_STABLE_S,
    SD_STOP_TIMEOUT_S,
)
from pipeline.common.log import Outage, exception_type_name
from pipeline.sd_import import metrics
from pipeline.sd_import.archive import ArchiveError, UnreadableSource, clean_tmp
from pipeline.sd_import.core import import_file
from pipeline.sd_import.files import Stability
from pipeline.sd_import.inbox import Inbox
from pipeline.sd_import.land import FallbackRejected

log = logging.getLogger(__name__)

TRANSIENT_ERRORS = (psycopg.OperationalError, psycopg.InterfaceError)
# Noch nicht fertig kopiert: so lange bis zur nächsten Prüfung.
NOT_STABLE_RETRY_S = 1.0


class ImportService:
    def __init__(
        self,
        connect: Callable[[], psycopg.Connection],
        inbox: Inbox,
        *,
        archive_root: Path,
        stop: threading.Event,
        outage: Outage,
        events: bool = True,
        stable_s: float = SD_STABLE_S,
        poll_s: float = SD_POLL_S,
        stop_timeout_s: float = SD_STOP_TIMEOUT_S,
        fatal_pauses_s: Sequence[float] = SD_FATAL_RETRY_PAUSES_S,
        reconnect_min_s: float = DB_RECONNECT_MIN_S,
        reconnect_max_s: float = DB_RECONNECT_MAX_S,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._connect = connect
        self._inbox = inbox
        self._archive_root = archive_root
        self._stop = stop
        self._outage = outage
        self._events = events
        self._stability = Stability(stable_s, clock)
        self._poll_s = poll_s
        self._stop_timeout_s = stop_timeout_s
        self._fatal_pauses_s = tuple(fatal_pauses_s)
        self._reconnect_min_s = reconnect_min_s
        self._reconnect_max_s = reconnect_max_s
        self._clock = clock

        self.failed = False
        self.imported = 0
        """Abgeschlossene Importe (``landed``, ``known``, ``failed``) in diesem Lauf."""
        self._conn: psycopg.Connection | None = None
        self._errors: set[Path] = set()
        self._fatal_attempt = 0
        self._last_scan = float("-inf")
        self._busy = threading.Event()

    # Schleife

    def run(self) -> int:
        """Bis zum Stopp-Signal importieren; liefert den Exit-Code."""
        removed = clean_tmp(self._archive_root)
        if removed:
            log.info("Reste im Archiv gelöscht", extra={"files": removed})
        self._inbox.prepare()
        if self._events:
            self._inbox.start_events()
        watchdog = threading.Thread(
            target=self._watch_stop, name="stop-watchdog", daemon=True
        )
        watchdog.start()
        try:
            self._loop()
        finally:
            self._inbox.stop_events()
            self._close()
        exit_code = 1 if self.failed else 0
        log.info("Dienst beendet", extra={"exit_code": exit_code})
        return exit_code

    def _loop(self) -> None:
        while not self._stop.is_set():
            until_scan = self._last_scan + self._poll_s - self._clock()
            if until_scan <= 0:
                self._scan()
                until_scan = self._poll_s
            path = self._inbox.next(min(0.5, until_scan))
            if path is None or self._stop.is_set():
                continue
            self._handle(path)
            if self.failed:
                return

    def _scan(self) -> None:
        self._last_scan = self._clock()
        try:
            count = self._inbox.scan()
        except OSError:
            log.exception("Inbox nicht lesbar")
            return
        log.debug("Inbox durchsucht", extra={"files": count})

    # Eine Datei

    def _handle(self, path: Path) -> None:
        try:
            if not path.exists():
                self._stability.forget(path)
                return
            if not self._stability.ready(path):
                log.debug(
                    "Datei noch nicht fertig kopiert", extra={"file_name": path.name}
                )
                self._inbox.enqueue(path, NOT_STABLE_RETRY_S)
                return
        except OSError:
            # Zwischen den Prüfungen verschwunden oder nicht lesbar: nächster Scan.
            self._stability.forget(path)
            return

        conn = self._ready()
        if conn is None:
            self._inbox.enqueue(path)
            return
        self._busy.set()
        try:
            result = import_file(conn, path, archive_root=self._archive_root)
        except TRANSIENT_ERRORS as exc:
            if not self._stop.is_set():
                self._outage.failed(exc)
            self._close()
            self._inbox.enqueue(path)
            return
        except UnreadableSource as exc:
            self._error_once(path, "Datei nicht lesbar", exc)
            return
        except ArchiveError as exc:
            self._error_once(path, "Archivieren gescheitert", exc)
            return
        except FallbackRejected as exc:
            self._error_once(path, "Import abgebrochen, Ersatzzeile abgelehnt", exc)
            return
        except Exception as exc:
            self._retry_after(path, exc)
            return
        finally:
            self._busy.clear()

        self._fatal_attempt = 0
        self._errors.discard(path)
        self._stability.forget(path)
        metrics.count(result)
        try:
            self._inbox.finish(path, result)
        except OSError:
            log.exception(
                "Datei nach dem Import nicht aufgeräumt",
                extra={"file_name": path.name, "status": result.status},
            )
        self.imported += 1

    def _error_once(self, path: Path, message: str, exc: Exception) -> None:
        """ERROR einmal je Datei und Prozesslauf; die Datei bleibt, der nächste Scan
        versucht es erneut."""
        if path in self._errors:
            log.debug(message, extra={"file_name": path.name, "reason": str(exc)})
            return
        self._errors.add(path)
        log.error(
            message,
            extra={
                "file_name": path.name,
                "reason": str(exc),
                "error_type": exception_type_name(exc),
            },
        )

    def _retry_after(self, path: Path, exc: Exception) -> None:
        """Schema-, Rechte- oder Programmfehler: Pause und neuer Versuch mit derselben
        Datei; nach dem letzten Versuch Ende."""
        if self._fatal_attempt >= len(self._fatal_pauses_s):
            log.critical(
                "Import dauerhaft gescheitert, Dienst beendet",
                exc_info=exc,
                extra={"file_name": path.name},
            )
            self.failed = True
            return
        log.error(
            "Import gescheitert",
            exc_info=exc,
            extra={
                "file_name": path.name,
                "attempt": self._fatal_attempt + 1,
                "error_type": exception_type_name(exc),
            },
        )
        pause = self._fatal_pauses_s[self._fatal_attempt]
        self._fatal_attempt += 1
        self._close()
        self._stop.wait(pause)
        self._inbox.enqueue(path)

    # Verbindung

    def _ready(self) -> psycopg.Connection | None:
        """Verbindung mit Backoff; ``None``, wenn vorher das Stopp-Signal kam."""
        if self._conn is not None and not self._conn.closed:
            return self._conn
        delay = self._reconnect_min_s
        while not self._stop.is_set():
            try:
                self._conn = self._connect()
            except TRANSIENT_ERRORS as exc:
                self._outage.failed(exc)
                self._stop.wait(delay)
                delay = min(delay * 2, self._reconnect_max_s)
                continue
            self._outage.recovered()
            return self._conn
        return None

    def _close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    # Beenden

    def _watch_stop(self) -> None:
        """Nach dem Stopp-Signal höchstens ``stop_timeout_s`` auf den laufenden Import
        warten, dann die Abfrage abbrechen (Rollback)."""
        self._stop.wait()
        deadline = self._clock() + self._stop_timeout_s
        while self._busy.is_set() and self._clock() < deadline:
            time.sleep(0.05)
        conn = self._conn
        if self._busy.is_set() and conn is not None and not conn.closed:
            log.warning("Frist beim Beenden abgelaufen, Import abgebrochen")
            conn.cancel_safe(timeout=2)
