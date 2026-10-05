"""Writer-Thread: Micro-Batches nach ``raw_messages`` schreiben, dann bestätigen.

Fehlerbehandlung nach docs/plan-mqtt-ingest.md, 4.2 und 4.5:

- DB weg (``OperationalError``, ``InterfaceError``): neu verbinden, denselben Batch
  unbegrenzt wiederholen, nichts bestätigen
- eine Zeile passt nicht (``DataError``, ``IntegrityError``): halbieren, bis sie gefunden
  ist, dann Ersatzzeile; scheitert auch die, Ende
- alles andere (Schema, Rechte, Programmfehler): bis zu 5 Versuche, dann Ende
- ein Ereignis für ``ingest_events`` lässt sich nicht schreiben: verwerfen

Beim Beenden gilt eine Frist ab dem Stopp-Signal; danach wird nichts mehr versucht und
nichts bestätigt. Der Broker hält alles Unbestätigte.
"""

import logging
import queue
import threading
import time
from collections.abc import Callable, Iterable, Sequence
from datetime import UTC, datetime
from uuid import UUID

import psycopg

from pipeline.common.config.pipeline import (
    DB_RECONNECT_MAX_S,
    DB_RECONNECT_MIN_S,
    INGEST_FATAL_RETRY_PAUSES_S,
    INGEST_MAX_BATCH,
    INGEST_MAX_DELAY_S,
    INGEST_STOP_TIMEOUT_S,
)
from pipeline.common.db import DbOutage
from pipeline.common.raw_store import copy_raw_messages, fallback_message
from pipeline.ingest_mqtt import metrics
from pipeline.ingest_mqtt.batching import collect_batch, take_all
from pipeline.ingest_mqtt.events import insert_events
from pipeline.ingest_mqtt.items import IngestEvent, QueueItem, Received
from pipeline.ingest_mqtt.rows import Prepared, prepare

log = logging.getLogger(__name__)

# Vorübergehend: Verbindung weg oder nicht nutzbar; neu verbinden und wiederholen.
TRANSIENT_ERRORS = (psycopg.OperationalError, psycopg.InterfaceError)
# Eine Zeile verletzt eine Bedingung von raw_messages.
ROW_ERRORS = (psycopg.DataError, psycopg.IntegrityError)


class FatalIngestError(Exception):
    """Schreiben dauerhaft unmöglich; der Dienst beendet sich ohne Ack."""


class DeadlineReached(Exception):
    """Die Frist für das Beenden ist abgelaufen."""


class Writer:
    def __init__(
        self,
        *,
        items: queue.Queue[QueueItem],
        ack: Callable[[Sequence[Received]], int],
        connect: Callable[[], psycopg.Connection],
        run_id: UUID,
        stop: threading.Event,
        outage: DbOutage,
        max_batch: int = INGEST_MAX_BATCH,
        max_delay_s: float = INGEST_MAX_DELAY_S,
        stop_timeout_s: float = INGEST_STOP_TIMEOUT_S,
        fatal_pauses_s: Sequence[float] = INGEST_FATAL_RETRY_PAUSES_S,
        reconnect_min_s: float = DB_RECONNECT_MIN_S,
        reconnect_max_s: float = DB_RECONNECT_MAX_S,
        clock: Callable[[], float] = time.monotonic,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._items = items
        self._ack = ack
        self._connect = connect
        self._run_id = run_id
        self._stop = stop
        self._outage = outage
        self._max_batch = max_batch
        self._max_delay_s = max_delay_s
        self._stop_timeout_s = stop_timeout_s
        self._fatal_pauses_s = tuple(fatal_pauses_s)
        self._reconnect_min_s = reconnect_min_s
        self._reconnect_max_s = reconnect_max_s
        self._clock = clock
        self._now = now
        self._conn: psycopg.Connection | None = None
        self._stop_deadline: float | None = None
        self.failed = threading.Event()

    # Schleife (Writer-Thread) -------------------------------------------------------------

    def run(self) -> None:
        """Batches schreiben, bis ``stop`` gesetzt ist. Ziel des Writer-Threads."""
        try:
            while not self._stop.is_set():
                batch = collect_batch(
                    self._items,
                    max_batch=self._max_batch,
                    max_delay_s=self._max_delay_s,
                    stop=self._stop,
                )
                if batch:
                    self.process(batch, ack=True)
        except DeadlineReached:
            log.warning("Frist beim Beenden abgelaufen, Batch nicht geschrieben")
        except FatalIngestError:
            self.failed.set()
        except Exception:
            log.critical("Unbehandelte Ausnahme im Writer", exc_info=True)
            self.failed.set()

    def drain(self, *, ack: bool, extra: Iterable[QueueItem] = ()) -> bool:
        """Queue ohne Warten leeren und schreiben; ``extra`` als Letztes.

        Für das Beenden im Haupt-Thread, nachdem der Writer-Thread fertig ist. Liefert
        ``False``, wenn die Frist ablief oder das Schreiben dauerhaft scheiterte.
        """
        try:
            while batch := take_all(self._items, self._max_batch):
                self.process(batch, ack=ack)
            if tail := list(extra):
                self.process(tail, ack=False)
        except DeadlineReached, FatalIngestError:
            return False
        return True

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    # Ein Batch -------------------------------------------------------------------------

    def process(self, batch: Sequence[QueueItem], *, ack: bool) -> None:
        """Batch in einer Transaktion schreiben, dann (bei ``ack``) bestätigen."""
        events = [item for item in batch if isinstance(item, IngestEvent)]
        received = [item for item in batch if isinstance(item, Received)]
        prepared = [prepare(item) for item in received]
        for p in prepared:
            metrics.RECEIVED.labels(kind=p.kind).inc()
            if p.row.decode_note:
                metrics.DECODE_NOTES.inc()

        self._write_with_retries(events, prepared)

        committed = self._now()
        if ack and received:
            self._ack(received)
        if received:
            metrics.STORED.inc(len(received))
            metrics.BATCH.observe(len(received))
            for p in prepared:
                metrics.STORE_DURATION.observe(
                    (committed - p.received.ts_received).total_seconds()
                )

    def _write_with_retries(
        self, events: Sequence[IngestEvent], prepared: Sequence[Prepared]
    ) -> None:
        fatal_attempt = 0
        while True:
            conn = self._ensure_connection()
            try:
                self._write(conn, events, prepared)
            except TRANSIENT_ERRORS as exc:
                metrics.STORE_FAILURES.inc()
                self._outage.failed(exc)
                self.close()
            except FatalIngestError:
                metrics.STORE_FAILURES.inc()
                raise
            except Exception as exc:
                metrics.STORE_FAILURES.inc()
                if fatal_attempt >= len(self._fatal_pauses_s):
                    log.critical("Schreiben dauerhaft gescheitert", exc_info=exc)
                    raise FatalIngestError from exc
                log.exception(
                    "Schreiben gescheitert", extra={"attempt": fatal_attempt + 1}
                )
                self._pause(self._fatal_pauses_s[fatal_attempt])
                fatal_attempt += 1
            else:
                return

    def _write(
        self,
        conn: psycopg.Connection,
        events: Sequence[IngestEvent],
        prepared: Sequence[Prepared],
    ) -> None:
        with conn.transaction():
            if events:
                self._write_events(conn, events)
            try:
                with conn.transaction():
                    copy_raw_messages(conn, [p.row for p in prepared])
            except ROW_ERRORS:
                log.exception("Zeile von raw_messages abgelehnt, suche sie")
                self._write_split(conn, prepared)

    def _write_events(
        self, conn: psycopg.Connection, events: Sequence[IngestEvent]
    ) -> None:
        """Ereignisse in einem eigenen Savepoint; ein Fehler hält die Nachrichten nie auf."""
        try:
            with conn.transaction():
                insert_events(conn, self._run_id, events)
        except TRANSIENT_ERRORS:
            raise
        except psycopg.Error:
            log.exception(
                "Ereignis nicht schreibbar, verworfen",
                extra={"events": [e.event for e in events]},
            )

    def _write_split(self, conn: psycopg.Connection, part: Sequence[Prepared]) -> None:
        """Halbieren, bis die abgelehnte Zeile gefunden ist; Reihenfolge bleibt erhalten."""
        try:
            with conn.transaction():
                copy_raw_messages(conn, [p.row for p in part])
        except ROW_ERRORS as exc:
            if len(part) == 1:
                self._write_fallback(conn, part[0], exc)
                return
            middle = len(part) // 2
            self._write_split(conn, part[:middle])
            self._write_split(conn, part[middle:])

    def _write_fallback(
        self, conn: psycopg.Connection, item: Prepared, exc: psycopg.Error
    ) -> None:
        row = fallback_message(item.row, item.received.payload, exc)
        try:
            with conn.transaction():
                copy_raw_messages(conn, [row])
        except ROW_ERRORS as fallback_exc:
            log.critical(
                "Ersatzzeile abgelehnt",
                exc_info=fallback_exc,
                extra={"topic": item.received.topic},
            )
            raise FatalIngestError from fallback_exc
        log.error(
            "Ersatzzeile gespeichert",
            extra={"topic": item.received.topic, "sqlstate": exc.sqlstate},
        )

    # Verbindung ---------------------------------------------------------------------------

    def _ensure_connection(self) -> psycopg.Connection:
        if self._conn is not None and not self._conn.closed:
            return self._conn
        delay = self._reconnect_min_s
        while True:
            self._check_deadline()
            try:
                self._conn = self._connect()
            except TRANSIENT_ERRORS as exc:
                self._outage.failed(exc)
                self._pause(delay)
                delay = min(delay * 2, self._reconnect_max_s)
                continue
            self._outage.recovered()
            return self._conn

    # Frist beim Beenden -----------------------------------------------------------------

    def _deadline(self) -> float | None:
        if not self._stop.is_set():
            return None
        if self._stop_deadline is None:
            self._stop_deadline = self._clock() + self._stop_timeout_s
        return self._stop_deadline

    def _check_deadline(self) -> None:
        deadline = self._deadline()
        if deadline is not None and self._clock() >= deadline:
            raise DeadlineReached

    def _pause(self, seconds: float) -> None:
        """Warten; ein Stopp-Signal verkürzt die Pause bis zur Frist."""
        end = self._clock() + seconds
        while (remaining := end - self._clock()) > 0:
            self._check_deadline()
            deadline = self._deadline()
            if deadline is not None:
                remaining = min(remaining, deadline - self._clock())
            if remaining <= 0:
                break
            self._stop.wait(min(remaining, 0.2))
        self._check_deadline()
