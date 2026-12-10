"""Ein Durchlauf des Abgleichs über alle offenen Boots (plan-abgleich.md 4).

Ein Boot ist eine Einheit: Scheitert er an Daten oder Logik, steht ein Ergebnis ``error``
in der Ergebnis-DB (der nächste Durchlauf versucht ihn erneut), und es geht mit dem
nächsten weiter. Verbindungsfehler gehen an den Aufrufer, der neu verbindet.
"""

import logging
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg

from pipeline.common.config.pipeline import EVAL_COMPARISON_SUBDIR, EVAL_ERROR_MAX_LEN
from pipeline.evaluation import metrics
from pipeline.evaluation.analyses.source_comparison import ANALYSIS, ANALYSIS_VERSION
from pipeline.evaluation.analyses.source_comparison.boot import compare_boot, counts
from pipeline.evaluation.analyses.source_comparison.compare import TABLES, TRANSPORT
from pipeline.evaluation.analyses.source_comparison.load import load_boot
from pipeline.evaluation.analyses.source_comparison.pending import (
    PendingBoot,
    pending_boots,
)
from pipeline.evaluation.analyses.source_comparison.store import (
    detail_path,
    next_comparison_id,
    save_error,
    save_ok,
    write_details,
)

log = logging.getLogger(__name__)

# Vorübergehend: Verbindung weg; der Aufrufer verbindet neu und wiederholt den Durchlauf.
TRANSIENT_ERRORS = (psycopg.OperationalError, psycopg.InterfaceError)

# Steht in jedem Ergebnis (params), damit ein Ergebnis ohne den Code lesbar bleibt.
PARAMS: dict[str, Any] = {
    "tables": [t.name for t in TABLES],
    "values_compared": [t.name for t in TABLES if t.compare_values],
    "transport_columns": sorted(TRANSPORT),
    "card": "uptime_ms zwischen Snapshots sd_state; ohne Telemetrie SD-seq-Bereich",
    "degraded": "uncertain",
    "target": "measurements 0 … n_data - 1",
}


@dataclass
class CycleResult:
    pending: int = 0
    ok: int = 0
    unchanged: int = 0
    failed: int = 0


def _shorten(text: str) -> str:
    text = text.strip() or "-"
    return (
        text if len(text) <= EVAL_ERROR_MAX_LEN else text[: EVAL_ERROR_MAX_LEN - 1] + "…"
    )


def run_cycle(
    raw: psycopg.Connection,
    results: psycopg.Connection,
    *,
    export_root: Path,
    pipeline_version: str,
    stop: threading.Event | None = None,
) -> CycleResult:
    boots = pending_boots(raw, results, ANALYSIS_VERSION)
    outcome = CycleResult(pending=len(boots))
    gauge = metrics.PENDING.labels(analysis=ANALYSIS)
    gauge.set(len(boots))
    log.info("Durchlauf begonnen", extra={"analysis": ANALYSIS, "pending": len(boots)})
    for boot in boots:
        if stop is not None and stop.is_set():
            break
        saved = _compare(raw, results, boot, export_root, pipeline_version)
        if saved is None:
            outcome.failed += 1
        elif saved:
            outcome.ok += 1
        else:
            outcome.unchanged += 1
        gauge.dec()
    log.info(
        "Durchlauf fertig",
        extra={
            "analysis": ANALYSIS,
            "pending": outcome.pending,
            "ok": outcome.ok,
            "unchanged": outcome.unchanged,
            "failed": outcome.failed,
        },
    )
    return outcome


def _compare(
    raw: psycopg.Connection,
    results: psycopg.Connection,
    boot: PendingBoot,
    export_root: Path,
    pipeline_version: str,
) -> bool | None:
    """``True``: gespeichert; ``False``: gab es schon; ``None``: gescheitert."""
    fields = {
        "device_id": boot.device_id,
        "boot_id": boot.boot_id,
        "import_ids": boot.import_ids,
    }
    start = time.perf_counter()
    try:
        result = compare_boot(load_boot(raw, boot.device_id, boot.boot_id))
        comparison_id = next_comparison_id(results)
        relative = None
        if not result.details.empty:
            relative = detail_path(
                EVAL_COMPARISON_SUBDIR, boot.device_id, boot.boot_id, comparison_id
            )
            write_details(result.details, export_root, relative)
        saved = save_ok(
            results,
            comparison_id=comparison_id,
            boot=boot,
            result=result,
            analysis_version=ANALYSIS_VERSION,
            pipeline_version=pipeline_version,
            params=PARAMS,
            relative_path=relative,
        )
    except TRANSIENT_ERRORS:
        raise
    except Exception as exc:
        log.exception("Abgleich gescheitert", extra=fields)
        metrics.RUNS.labels(analysis=ANALYSIS, result="error").inc()
        save_error(
            results,
            boot=boot,
            analysis_version=ANALYSIS_VERSION,
            pipeline_version=pipeline_version,
            params=PARAMS,
            error=_shorten(f"{type(exc).__name__}: {exc}"),
        )
        return None
    duration = time.perf_counter() - start
    metrics.RUNS.labels(analysis=ANALYSIS, result="ok").inc()
    metrics.DURATION.labels(analysis=ANALYSIS).observe(duration)
    log.info(
        "Boot abgeglichen" if saved else "Boot schon abgeglichen",
        extra=fields
        | dict(counts(result))
        | {"card_basis": result.card_basis, "duration_s": round(duration, 3)},
    )
    return saved
