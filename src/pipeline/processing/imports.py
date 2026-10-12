"""Abschluss von SD-Importen (ADR 0003 D3, docs/plan-processor.md 7, P9, P10, O3, O4).

Nach jeder Abholrunde: Jeder Import mit ``landed``, dessen Zeilen alle eine Stand-Zeile
haben, wird in einer eigenen Transaktion abgeschlossen:

1. Status ``complete``, wenn die letzte Zeile nicht abgeschnitten ist (``line_no =
   lines_total`` mit ``error_stage = json``) und für jede Messreihe der Datei ihr
   Ende-Datensatz **in dieser Datei** steht (eine ``run``-Zeile mit ``seq = seq_end``,
   auch ``superseded``/``duplicate``); sonst ``incomplete``.
2. ``runs.sd_imported_at`` = ``ts_received`` der Zeilen (auch bei einem zweiten Import
   derselben Messreihe, O4) und je Messreihe ein ``run_events``-Eintrag ``sd_import``.

Scheitert der Abschluss eines Imports (außer bei verlorener Verbindung), bleibt er
``landed``, ein ERROR je Import und Prozesslauf, neuer Versuch in der nächsten Runde (O3).
"""

import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal

import psycopg

from pipeline.common.log import exception_type_name
from pipeline.processing import metrics

log = logging.getLogger(__name__)

TRANSIENT_ERRORS = (psycopg.OperationalError, psycopg.InterfaceError)

type ImportStatus = Literal["complete", "incomplete"]

_CANDIDATES = (
    "SELECT i.import_id, i.file_name, i.lines_total, i.imported_at FROM imports i"
    " WHERE i.status = 'landed' AND NOT EXISTS ("
    "  SELECT 1 FROM raw_messages m WHERE m.import_id = i.import_id AND NOT EXISTS ("
    "   SELECT 1 FROM raw_processing p"
    "   WHERE p.raw_id = m.id AND p.ts_received = m.ts_received))"
    " ORDER BY i.import_id"
)
_RECEIVED = "SELECT max(ts_received) FROM raw_messages WHERE import_id = %s"
_TRUNCATED = (
    "SELECT EXISTS (SELECT 1 FROM raw_messages m JOIN raw_processing p"
    " ON p.raw_id = m.id AND p.ts_received = m.ts_received"
    " WHERE m.import_id = %s AND m.line_no = %s AND p.error_stage = 'json')"
)
_RUNS = (
    "SELECT r.device_id, r.run_id, r.state,"
    " EXISTS (SELECT 1 FROM raw_messages m2 JOIN raw_processing p2"
    "  ON p2.raw_id = m2.id AND p2.ts_received = m2.ts_received"
    "  WHERE m2.import_id = %(import_id)s AND p2.kind = 'run'"
    "  AND p2.device_id = r.device_id AND p2.boot_id = r.boot_id"
    "  AND p2.seq = r.seq_end AND p2.result NOT IN ('error', 'ignored')) AS has_end"
    " FROM runs r JOIN (SELECT DISTINCT p.device_id, p.run_id FROM raw_messages m"
    "  JOIN raw_processing p ON p.raw_id = m.id AND p.ts_received = m.ts_received"
    "  WHERE m.import_id = %(import_id)s AND p.run_id IS NOT NULL"
    "  AND p.result NOT IN ('error', 'ignored')) k"
    " ON r.device_id = k.device_id AND r.run_id = k.run_id"
    " ORDER BY r.device_id, r.run_id"
)


@dataclass(frozen=True, slots=True)
class Completed:
    import_id: int
    status: ImportStatus
    runs: int


@dataclass
class ImportCloser:
    """Schließt fertige Importe ab; merkt sich, für welche schon ein ERROR geloggt ist."""

    failed: set[int] = field(default_factory=set)

    def run(self, conn: psycopg.Connection) -> list[Completed]:
        done = []
        candidates = conn.execute(_CANDIDATES).fetchall()
        for import_id, file_name, lines_total, imported_at in candidates:
            try:
                with conn.transaction():
                    result = _complete(
                        conn, import_id, file_name, lines_total, imported_at
                    )
            except TRANSIENT_ERRORS:
                raise
            except Exception as exc:
                if import_id not in self.failed:
                    self.failed.add(import_id)
                    log.exception(
                        "SD-Import nicht abschließbar, später erneut",
                        extra={
                            "import_id": import_id,
                            "error_type": exception_type_name(exc),
                        },
                    )
                continue
            self.failed.discard(import_id)
            metrics.SD_IMPORTS_COMPLETED.labels(status=result.status).inc()
            log.info(
                "SD-Import abgeschlossen",
                extra={
                    "import_id": import_id,
                    "status": result.status,
                    "runs": result.runs,
                },
            )
            done.append(result)
        return done


def _complete(
    conn: psycopg.Connection,
    import_id: int,
    file_name: str,
    lines_total: int,
    imported_at: datetime,
) -> Completed:
    row = conn.execute(_RECEIVED, (import_id,)).fetchone()
    ts = row[0] if row and row[0] is not None else imported_at
    truncated_row = conn.execute(_TRUNCATED, (import_id, lines_total)).fetchone()
    truncated = bool(truncated_row and truncated_row[0])
    runs = conn.execute(_RUNS, {"import_id": import_id}).fetchall()
    complete = not truncated and all(has_end for *_, has_end in runs)
    status: ImportStatus = "complete" if complete else "incomplete"
    detail = f"import_id={import_id} file={file_name}"
    for device_id, run_id, state, _has_end in runs:
        conn.execute(
            "UPDATE runs SET sd_imported_at = %s WHERE device_id = %s AND run_id = %s",
            (ts, device_id, run_id),
        )
        conn.execute(
            "INSERT INTO run_events (device_id, run_id, ts, old_state, new_state, trigger,"
            " source, detail) VALUES (%s, %s, %s, %s, %s, 'sd_import', 'sd', %s)",
            (device_id, run_id, ts, state, state, detail),
        )
    conn.execute(
        "UPDATE imports SET status = %s WHERE import_id = %s AND status = 'landed'",
        (status, import_id),
    )
    return Completed(import_id, status, len(runs))
