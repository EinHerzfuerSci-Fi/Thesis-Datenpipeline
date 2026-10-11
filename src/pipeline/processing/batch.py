"""Ein Batch mit DB (docs/plan-processor.md 5, 6.2, 6.3): Cache laden, Kern ausführen,
in einer Transaktion schreiben.

Lehnt die DB den Batch ab (``DataError``, ``IntegrityError``: ``CHECK``, FK, Unique), wird
halbiert, wie beim Ingestor, bis die Nachricht gefunden ist; sie bekommt ``error``/``db``.
Scheitert auch ihre Fehler-Stand-Zeile, ist das ein Bug, keine Giftnachricht: ``Halted``
(ADR 0003, B5). Alle anderen Ausnahmen (Verbindung weg, Rechte, Programmfehler) gehen an
den Dienst, der neu verbindet bzw. aufgibt.

Der Zugriff auf die DB steckt hinter ``Store``, damit Halbieren und Anhalten ohne DB
testbar sind.
"""

from collections.abc import Sequence
from contextlib import AbstractContextManager
from typing import Any, Protocol

import psycopg

from pipeline.common.log import exception_type_name
from pipeline.processing.core import BatchResult, process_batch
from pipeline.processing.dedup import FirstCopies
from pipeline.processing.parse import Parsed, parse
from pipeline.processing.queries import DbFirstCopies, load_cache
from pipeline.processing.rows import Outcome, RawRow
from pipeline.processing.state import Cache
from pipeline.processing.writes import write_batch, write_outcomes

# Eine Zeile passt nicht zur DB: halbieren (vgl. plan-mqtt-ingest.md 4.5).
ROW_ERRORS = (psycopg.DataError, psycopg.IntegrityError)

type Outcomes = list[tuple[RawRow, Outcome]]


class Halted(Exception):
    """Die Stand-Zeile einer einzelnen Nachricht lässt sich nicht schreiben (6.3)."""

    def __init__(self, raw: RawRow, cause: BaseException) -> None:
        super().__init__(f"raw_id {raw.id}: {type(cause).__name__}: {cause}")
        self.raw = raw
        self.cause = cause


class Store(Protocol):
    def transaction(self) -> AbstractContextManager[Any]: ...
    def load(self, cache: Cache, parsed: Sequence[Parsed]) -> None: ...
    def copies(self) -> FirstCopies: ...
    def write(self, result: BatchResult) -> None: ...
    def write_outcomes(self, outcomes: Outcomes) -> None: ...


class DbStore:
    """``Store`` über eine Verbindung als Rolle ``processor`` (``autocommit``)."""

    def __init__(self, conn: psycopg.Connection, version: str) -> None:
        self.conn = conn
        self.version = version

    def transaction(self) -> AbstractContextManager[Any]:
        return self.conn.transaction()

    def load(self, cache: Cache, parsed: Sequence[Parsed]) -> None:
        load_cache(self.conn, cache, parsed)

    def copies(self) -> FirstCopies:
        return DbFirstCopies(self.conn)

    def write(self, result: BatchResult) -> None:
        write_batch(self.conn, result.overlay, result.outcomes, self.version)

    def write_outcomes(self, outcomes: Outcomes) -> None:
        write_outcomes(self.conn, outcomes, self.version)


def run_batch(store: Store, raws: Sequence[RawRow], cache: Cache) -> Outcomes:
    """Batch verarbeiten und schreiben; liefert die Stand-Zeilen in Nachrichtenfolge.

    Erst nach dem Commit übernimmt der Cache die Änderungen; bei einem Rollback bleiben
    nur die geladenen Einträge (bestätigte DB-Zeilen).
    """
    if not raws:
        return []
    parsed = [parse(raw) for raw in raws]
    try:
        with store.transaction():
            store.load(cache, [p for p in parsed if isinstance(p, Parsed)])
            result = process_batch(raws, cache, store.copies(), parsed=parsed)
            store.write(result)
    except ROW_ERRORS as exc:
        if len(raws) == 1:
            return [_db_error(store, raws[0], exc)]
        middle = len(raws) // 2
        return run_batch(store, raws[:middle], cache) + run_batch(
            store, raws[middle:], cache
        )
    result.overlay.commit()
    return result.outcomes


def _db_error(store: Store, raw: RawRow, exc: psycopg.Error) -> tuple[RawRow, Outcome]:
    outcome = db_error_outcome(raw, exc)
    try:
        with store.transaction():
            store.write_outcomes([(raw, outcome)])
    except ROW_ERRORS as again:
        raise Halted(raw, again) from exc
    return raw, outcome


def db_error_outcome(raw: RawRow, exc: psycopg.Error) -> Outcome:
    """Stand-Zeile ``error``/``db`` für eine Nachricht, die die DB abgelehnt hat.

    ``error_code`` ist der Name des verletzten Constraints (stabil, z. B.
    ``runs_end_after_start``), sonst der SQLSTATE (Trigger, ``DataError``), sonst die
    Ausnahmeklasse. Die Schlüsselangaben kommen aus der gelesenen Nachricht, damit die
    Zeile zum Datensatz führt.
    """
    diag = exc.diag
    code = diag.constraint_name or exc.sqlstate or exception_type_name(exc)
    lines = str(exc).splitlines()
    message = diag.message_primary or (lines[0] if lines else type(exc).__name__)
    if diag.message_detail:
        message = f"{message} ({diag.message_detail})"
    parsed = parse(raw)
    known = parsed.outcome() if isinstance(parsed, Parsed) else parsed
    return known.failed("db", code, message)
