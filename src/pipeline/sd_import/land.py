"""Eine Datei anlanden: ``imports``-Zeile und alle Zeilen in **einer** Transaktion
(ADR 0003 D1, ADR 0012 D2, D3, E1; plan-sd-import.md 5.2).

Zwei Durchgänge über die Archivdatei: erst zählen (``lines_total`` steht in der
``imports``-Zeile, und ``ingestor`` darf nicht ``UPDATE``), dann schreiben. Bleibt keine
Zeile übrig, entsteht nur eine ``imports``-Zeile mit ``failed`` und „Datei leer“.

Die Zeilen gehen blockweise per ``COPY`` in Savepoints. Lehnt die DB einen Block ab
(``DataError``, ``IntegrityError``), wird er halbiert, bis die Zeile gefunden ist; sie
wird als Ersatzzeile (Base64) geschrieben. Scheitert auch die, bricht die ganze
Transaktion ab (``FallbackRejected``), die Datei bleibt liegen und ihr Hash frei.
"""

import logging
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Literal

import psycopg
from psycopg.errors import UniqueViolation

from pipeline.common.config.pipeline import SD_COPY_BLOCK, SD_READ_BLOCK_B
from pipeline.common.log import log_context
from pipeline.common.raw_store import RawMessage, copy_raw_messages, fallback_message
from pipeline.sd_import.lines import Line, LineCount, count_lines, iter_lines

log = logging.getLogger(__name__)

# Eine Zeile verletzt eine Bedingung von raw_messages.
ROW_ERRORS = (psycopg.DataError, psycopg.IntegrityError)

EMPTY_FILE_ERROR = "Datei leer"

_INSERT_IMPORT = (
    "INSERT INTO imports (file_hash, file_name, archive_path, imported_at, status,"
    " lines_total, error) VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING import_id"
)
_FIND_IMPORT = "SELECT import_id FROM imports WHERE file_hash = %s"


class AlreadyKnown(Exception):
    """``file_hash`` steht schon in ``imports`` (gleichzeitiger Import, ADR 0012 A1)."""


class FallbackRejected(Exception):
    """Auch die Ersatzzeile wurde abgelehnt; die Transaktion ist zurückgerollt."""

    def __init__(self, line_no: int, cause: psycopg.Error) -> None:
        super().__init__(f"Ersatzzeile für Zeile {line_no} abgelehnt: {cause}")
        self.line_no = line_no
        self.cause = cause


@dataclass(frozen=True, slots=True)
class FileMeta:
    file_hash: str
    file_name: str
    archive_path: str
    """Relativ zum Archiv, wie in ``imports.archive_path``."""
    imported_at: datetime


@dataclass(frozen=True, slots=True)
class Landed:
    status: Literal["landed", "failed"]
    import_id: int
    count: LineCount
    fallbacks: int
    error: str | None = None


def find_import(conn: psycopg.Connection, file_hash: str) -> int | None:
    """``import_id`` einer früheren Zeile mit diesem Hash, sonst ``None``."""
    row = conn.execute(_FIND_IMPORT, (file_hash,)).fetchone()
    return row[0] if row else None


def land_file(
    conn: psycopg.Connection,
    archive_file: Path,
    meta: FileMeta,
    *,
    copy_block: int = SD_COPY_BLOCK,
    read_block: int = SD_READ_BLOCK_B,
) -> Landed:
    """Zeilen der Archivdatei anlanden; ``conn`` darf keine offene Transaktion haben."""
    with archive_file.open("rb") as fp:
        count = count_lines(fp, block_size=read_block)
    if count.lines == 0:
        with conn.transaction():
            import_id = _insert_import(conn, meta, "failed", 0, EMPTY_FILE_ERROR)
        return Landed("failed", import_id, count, 0, EMPTY_FILE_ERROR)

    fallbacks = 0
    with conn.transaction():
        import_id = _insert_import(conn, meta, "landed", count.lines_total, None)
        with log_context(import_id=import_id), archive_file.open("rb") as fp:
            for block in _blocks(fp, import_id, meta.imported_at, copy_block, read_block):
                fallbacks += _write_block(conn, block)
    return Landed("landed", import_id, count, fallbacks)


def _lock_key(file_hash: str) -> int:
    """64-Bit-Schlüssel für ``pg_advisory_xact_lock`` aus den ersten 16 Hex-Zeichen."""
    return int.from_bytes(bytes.fromhex(file_hash[:16]), "big", signed=True)


def _insert_import(
    conn: psycopg.Connection,
    meta: FileMeta,
    status: str,
    lines_total: int,
    error: str | None,
) -> int:
    # Sperre je Hash bis zum Ende der Transaktion: Importieren Dienst und CLI dieselbe
    # Datei gleichzeitig, wartet der zweite hier, nicht im INSERT. Sonst hält sein
    # wartendes INSERT eine Sperre auf imports, die das COPY des ersten beim Anlegen
    # eines neuen Chunks von raw_messages (FK auf imports) braucht: Deadlock.
    conn.execute("SELECT pg_advisory_xact_lock(%s)", (_lock_key(meta.file_hash),))
    try:
        row = conn.execute(
            _INSERT_IMPORT,
            (
                meta.file_hash,
                meta.file_name,
                meta.archive_path,
                meta.imported_at,
                status,
                lines_total,
                error,
            ),
        ).fetchone()
    except UniqueViolation as exc:
        raise AlreadyKnown(meta.file_hash) from exc
    assert row is not None  # noqa: S101 (RETURNING liefert immer eine Zeile)
    return row[0]


@dataclass(frozen=True, slots=True)
class Prepared:
    line: Line
    row: RawMessage


def _blocks(
    fp, import_id: int, imported_at: datetime, copy_block: int, read_block: int
) -> Iterator[list[Prepared]]:
    block: list[Prepared] = []
    for line in iter_lines(fp, block_size=read_block):
        row = RawMessage(
            ts_received=imported_at,
            source="sd",
            payload=line.text,
            import_id=import_id,
            line_no=line.line_no,
            decode_note=line.decode_note,
        )
        block.append(Prepared(line, row))
        if len(block) >= copy_block:
            yield block
            block = []
    if block:
        yield block


def _write_block(conn: psycopg.Connection, block: Sequence[Prepared]) -> int:
    """Block in einem Savepoint schreiben; liefert die Anzahl der Ersatzzeilen."""
    try:
        with conn.transaction():
            copy_raw_messages(conn, [p.row for p in block])
    except ROW_ERRORS:
        log.exception(
            "Zeile von raw_messages abgelehnt, suche sie",
            extra={"first_line_no": block[0].line.line_no, "lines": len(block)},
        )
        return _write_split(conn, block)
    return 0


def _write_split(conn: psycopg.Connection, part: Sequence[Prepared]) -> int:
    """Halbieren, bis die abgelehnte Zeile gefunden ist; die Reihenfolge bleibt."""
    try:
        with conn.transaction():
            copy_raw_messages(conn, [p.row for p in part])
    except ROW_ERRORS as exc:
        if len(part) == 1:
            _write_fallback(conn, part[0], exc)
            return 1
        middle = len(part) // 2
        return _write_split(conn, part[:middle]) + _write_split(conn, part[middle:])
    return 0


def _write_fallback(conn: psycopg.Connection, item: Prepared, exc: psycopg.Error) -> None:
    row = fallback_message(item.row, item.line.raw, exc)
    try:
        with conn.transaction():
            copy_raw_messages(conn, [row])
    except ROW_ERRORS as fallback_exc:
        log.critical(
            "Ersatzzeile abgelehnt, Import abgebrochen",
            exc_info=fallback_exc,
            extra={"line_no": item.line.line_no},
        )
        raise FallbackRejected(item.line.line_no, fallback_exc) from fallback_exc
    log.error(
        "Ersatzzeile gespeichert",
        exc_info=exc,
        extra={"line_no": item.line.line_no, "sqlstate": exc.sqlstate},
    )
