"""``python -m pipeline.sd_import import <pfad>…`` (ADR 0012, A2; plan-sd-import.md 4.3).

Pfade sind Dateien oder Ordner; Ordner werden rekursiv mit dem Filter aus D1 durchsucht,
eine direkt genannte Datei wird genommen, wie sie ist. Je Datei eine Zeile auf stdout::

    landed   import_id=17 lines=86412 skipped=1   2026-10-20/3f9a0c1b2d4e_run_0007.jsonl
    known    import_id=16                         run_0006.jsonl
    failed   Datei leer                           boot_0003.jsonl
    error    nicht lesbar: …                      kaputt.jsonl

Exit 0, wenn jede Datei ``landed`` oder ``known`` ist, sonst 1. Logs gehen als JSON auf
stderr. Ist die DB nicht erreichbar, wird ``attempts``-mal neu verbunden, dann Exit 1;
Schema-, Rechte- oder Programmfehler beenden den Lauf sofort mit Exit 1.
"""

import logging
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TextIO

import psycopg

from pipeline.common.config.pipeline import (
    DB_RECONNECT_MAX_S,
    DB_RECONNECT_MIN_S,
    SD_CLI_DB_ATTEMPTS,
)
from pipeline.common.db import DbOutage
from pipeline.common.log import exception_type_name
from pipeline.sd_import.archive import ArchiveError, UnreadableSource
from pipeline.sd_import.core import ImportResult, import_file
from pipeline.sd_import.files import is_candidate, walk
from pipeline.sd_import.land import FallbackRejected

log = logging.getLogger(__name__)

TRANSIENT_ERRORS = (psycopg.OperationalError, psycopg.InterfaceError)


class MissingPath(Exception):
    """Ein genannter Pfad existiert nicht."""


def collect(paths: Sequence[Path]) -> list[Path]:
    """Dateien in der Reihenfolge der Argumente; Ordner rekursiv und gefiltert (D1)."""
    files: list[Path] = []
    for path in paths:
        if path.is_dir():
            files.extend(p for p in walk(path) if is_candidate(p, path))
        elif path.is_file():
            files.append(path)
        else:
            raise MissingPath(str(path))
    return files


def format_line(result: ImportResult) -> str:
    match result.status:
        case "landed":
            detail = (
                f"import_id={result.import_id} lines={result.lines} "
                f"skipped={result.skipped}"
            )
            if result.fallbacks:
                detail += f" fallbacks={result.fallbacks}"
            where = result.archive_path or result.file_name
        case "known":
            detail = f"import_id={result.import_id}"
            where = result.file_name
        case _:
            detail = result.error or ""
            where = result.file_name
    return f"{result.status:<8} {detail:<40} {where}"


def error_line(path: Path, reason: str) -> str:
    return f"{'error':<8} {reason:<40} {path.name}"


class CliImporter:
    def __init__(
        self,
        connect: Callable[[], psycopg.Connection],
        *,
        archive_root: Path,
        out: TextIO,
        outage: DbOutage,
        attempts: int = SD_CLI_DB_ATTEMPTS,
        reconnect_min_s: float = DB_RECONNECT_MIN_S,
        reconnect_max_s: float = DB_RECONNECT_MAX_S,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._connect = connect
        self._archive_root = archive_root
        self._out = out
        self._outage = outage
        self._attempts = attempts
        self._reconnect_min_s = reconnect_min_s
        self._reconnect_max_s = reconnect_max_s
        self._sleep = sleep
        self._conn: psycopg.Connection | None = None

    def run(self, files: Sequence[Path]) -> int:
        """Alle Dateien importieren; liefert den Exit-Code."""
        failed = 0
        try:
            for path in files:
                try:
                    ok = self._one(path)
                except TRANSIENT_ERRORS:
                    self._print(error_line(path, "Rohdaten-DB nicht erreichbar"))
                    return 1
                except Exception as exc:
                    log.critical("Import dauerhaft gescheitert", exc_info=exc)
                    self._print(error_line(path, exception_type_name(exc)))
                    return 1
                if not ok:
                    failed += 1
        finally:
            self.close()
        return 1 if failed else 0

    def _one(self, path: Path) -> bool:
        """``True``, wenn die Datei ``landed`` oder ``known`` ist."""
        attempt = 0
        delay = self._reconnect_min_s
        while True:
            try:
                conn = self._ensure_connection()
                result = import_file(conn, path, archive_root=self._archive_root)
            except TRANSIENT_ERRORS as exc:
                self._outage.failed(exc)
                self.close()
                attempt += 1
                if attempt >= self._attempts:
                    raise
                self._sleep(delay)
                delay = min(delay * 2, self._reconnect_max_s)
                continue
            except UnreadableSource as exc:
                log.error(  # noqa: TRY400 (Grund steht in reason, kein Stacktrace nötig)
                    "Datei nicht lesbar",
                    extra={"file_name": path.name, "reason": str(exc)},
                )
                self._print(error_line(path, f"nicht lesbar: {exc}"))
                return False
            except ArchiveError as exc:
                log.error(  # noqa: TRY400
                    "Archivieren gescheitert",
                    extra={"file_name": path.name, "reason": str(exc)},
                )
                self._print(error_line(path, f"Archiv: {exc}"))
                return False
            except FallbackRejected as exc:
                self._print(error_line(path, str(exc)))
                return False
            self._print(format_line(result))
            return result.ok

    def _ensure_connection(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = self._connect()
            self._outage.recovered()
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _print(self, line: str) -> None:
        self._out.write(line + "\n")
        self._out.flush()
