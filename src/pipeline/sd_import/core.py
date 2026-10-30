"""Der gemeinsame Kern: eine Datei importieren (ADR 0012, A1; plan-sd-import.md 4.1).

``import_file`` kennt weder Inbox noch Terminal; Dienst, CLI und später ein HTTP-Handler
rufen es gleich auf. Ablauf:

1. ``imported_at`` festhalten, Datei ins Archiv kopieren und dabei hashen (``.tmp/``).
2. Hash schon in ``imports``? Dann die Kopie verwerfen, Ergebnis ``known``.
3. Kopie atomar an ihren Platz im Archiv (eine vorhandene gleiche Datei wird
   wiederverwendet), ``0444``.
4. Aus der **Archivdatei** anlanden (``land_file``): ``landed``, ``failed`` („Datei
   leer“) oder ``known`` (gleichzeitiger Import, ``UniqueViolation``).

Die Quelle wird nie verändert (C4). Fehler, die der Aufrufer behandelt:
``UnreadableSource``, ``ArchiveError`` (Datei bleibt liegen), ``FallbackRejected`` und
``psycopg.Error`` (vorübergehend oder fatal, je nach Klasse).
"""

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import psycopg

from pipeline.common.log import log_context
from pipeline.sd_import.archive import archive_path, copy_hashing
from pipeline.sd_import.land import (
    EMPTY_FILE_ERROR,
    AlreadyKnown,
    FileMeta,
    find_import,
    land_file,
)
from pipeline.sd_import.lines import LineCount

log = logging.getLogger(__name__)

type Status = Literal["landed", "known", "failed"]


@dataclass(frozen=True, slots=True)
class ImportResult:
    status: Status
    file_name: str
    file_hash: str
    import_id: int | None
    """Bei ``known`` die ``import_id`` der früheren Zeile."""
    archive_path: str | None
    """Relativ zum Archiv; ``None`` bei ``known``."""
    lines_total: int = 0
    lines: int = 0
    skipped: int = 0
    decode_notes: int = 0
    fallbacks: int = 0
    error: str | None = None
    duration_s: float = 0.0

    @property
    def ok(self) -> bool:
        """``landed`` oder ``known``: nichts zu tun (Exit-Code der CLI, ADR 0012 A2)."""
        return self.status in ("landed", "known")


def import_file(
    conn: psycopg.Connection,
    path: Path,
    *,
    archive_root: Path,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    clock: Callable[[], float] = time.monotonic,
) -> ImportResult:
    """Eine Datei importieren; ``conn`` ohne offene Transaktion (``autocommit``)."""
    started = clock()
    imported_at = now()
    with log_context(file_name=path.name):
        log.info("Datei erkannt", extra={"path": str(path)})
        staged = copy_hashing(path, archive_root)
        earlier = find_import(conn, staged.digest)
        if earlier is not None:
            staged.discard()
            log.info("Datei bekannt", extra={"import_id": earlier})
            return ImportResult(
                "known",
                path.name,
                staged.digest,
                earlier,
                None,
                duration_s=clock() - started,
            )
        relative = archive_path(imported_at, staged.digest, path.name)
        archive_file = staged.commit(relative)
        meta = FileMeta(staged.digest, path.name, relative.as_posix(), imported_at)
        try:
            landed = land_file(conn, archive_file, meta)
        except AlreadyKnown:
            earlier = find_import(conn, staged.digest)
            log.info(
                "Datei bekannt (gleichzeitig importiert)", extra={"import_id": earlier}
            )
            return ImportResult(
                "known",
                path.name,
                staged.digest,
                earlier,
                relative.as_posix(),
                duration_s=clock() - started,
            )
        result = _result(
            path.name, staged.digest, relative.as_posix(), landed, clock() - started
        )
        if result.status == "failed":
            log.error(
                "Datei leer", extra={"import_id": result.import_id, "error": result.error}
            )
        else:
            log.info(
                "Datei angelandet",
                extra={
                    "import_id": result.import_id,
                    "lines_total": result.lines_total,
                    "lines": result.lines,
                    "lines_skipped": result.skipped,
                    "decode_notes": result.decode_notes,
                    "fallbacks": result.fallbacks,
                    "duration_s": round(result.duration_s, 3),
                },
            )
        return result


def _result(
    name: str, digest: str, relative: str, landed, duration_s: float
) -> ImportResult:
    count: LineCount = landed.count
    return ImportResult(
        landed.status,
        name,
        digest,
        landed.import_id,
        relative,
        lines_total=count.lines_total,
        lines=count.lines,
        skipped=count.skipped,
        decode_notes=count.decode_notes,
        fallbacks=landed.fallbacks,
        error=landed.error,
        duration_s=duration_s,
    )


__all__ = ["EMPTY_FILE_ERROR", "ImportResult", "Status", "import_file"]
