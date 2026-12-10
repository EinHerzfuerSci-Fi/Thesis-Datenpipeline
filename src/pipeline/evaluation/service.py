"""Der Dienst ``evaluator``: alle ``EVAL_INTERVAL_S`` ein Durchlauf, einer direkt nach
dem Start (ADR 0013, B; plan-abgleich.md 3.1).

Jeder Durchlauf verbindet sich neu mit beiden DBs; zwischen zwei Durchläufen gibt es
keine Verbindung, die wegbrechen könnte. Fällt eine DB während eines Durchlaufs aus,
wird er mit wachsender Pause wiederholt, bis er gelingt oder der Dienst gestoppt wird.
Andere Fehler außerhalb der Boots (Schema, Rechte, Programmfehler): ERROR, und der
nächste Versuch folgt erst im nächsten Takt; der Alarm auf den letzten Durchlauf zeigt
das (plan-abgleich.md 7).
"""

import logging
import threading
import time
from collections.abc import Callable
from pathlib import Path

import psycopg

from pipeline.common.config.pipeline import (
    DB_RECONNECT_MAX_S,
    DB_RECONNECT_MIN_S,
    EVAL_INTERVAL_S,
)
from pipeline.common.db import DbOutage
from pipeline.evaluation import metrics
from pipeline.evaluation.analyses.source_comparison import ANALYSIS
from pipeline.evaluation.analyses.source_comparison.cycle import (
    TRANSIENT_ERRORS,
    CycleResult,
    run_cycle,
)

log = logging.getLogger(__name__)


class EvaluatorService:
    def __init__(
        self,
        connect_raw: Callable[[], psycopg.Connection],
        connect_results: Callable[[], psycopg.Connection],
        *,
        stop: threading.Event,
        export_root: Path,
        pipeline_version: str,
        raw_outage: DbOutage,
        results_outage: DbOutage,
        interval_s: float = EVAL_INTERVAL_S,
        reconnect_min_s: float = DB_RECONNECT_MIN_S,
        reconnect_max_s: float = DB_RECONNECT_MAX_S,
    ) -> None:
        self._connect_raw = connect_raw
        self._connect_results = connect_results
        self._stop = stop
        self._export_root = export_root
        self._pipeline_version = pipeline_version
        self._raw_outage = raw_outage
        self._results_outage = results_outage
        self._interval_s = interval_s
        self._reconnect_min_s = reconnect_min_s
        self._reconnect_max_s = reconnect_max_s

    def run(self) -> int:
        """Bis zum Stopp-Signal; liefert den Exit-Code."""
        metrics.init(ANALYSIS)
        # Vor dem ersten Durchlauf der Start: Der Alarm (9 h) misst dann ab hier.
        metrics.LAST_CYCLE.set(time.time())
        while not self._stop.is_set():
            self.cycle()
            self._stop.wait(self._interval_s)
        log.info("Dienst beendet")
        return 0

    def cycle(self) -> CycleResult | None:
        """Ein Durchlauf, bei DB-Ausfall wiederholt; ``None`` bei Stopp oder Fehler."""
        pause = self._reconnect_min_s
        while not self._stop.is_set():
            try:
                outcome = self._attempt()
            except TRANSIENT_ERRORS:
                self._stop.wait(pause)
                pause = min(pause * 2, self._reconnect_max_s)
                continue
            except Exception:
                log.exception("Durchlauf gescheitert", extra={"analysis": ANALYSIS})
                return None
            if not self._stop.is_set():
                metrics.LAST_CYCLE.set(time.time())
            return outcome
        return None

    def _attempt(self) -> CycleResult:
        raw = self._open(self._connect_raw, self._raw_outage)
        with raw:
            results = self._open(self._connect_results, self._results_outage)
            with results:
                try:
                    return run_cycle(
                        raw,
                        results,
                        export_root=self._export_root,
                        pipeline_version=self._pipeline_version,
                        stop=self._stop,
                    )
                except TRANSIENT_ERRORS as exc:
                    # Welche Verbindung? Die kaputte meldet broken.
                    outage = self._raw_outage if raw.broken else self._results_outage
                    outage.failed(exc)
                    raise

    @staticmethod
    def _open(
        connect: Callable[[], psycopg.Connection], outage: DbOutage
    ) -> psycopg.Connection:
        try:
            conn = connect()
        except TRANSIENT_ERRORS as exc:
            outage.failed(exc)
            raise
        outage.recovered()
        return conn
