"""Metriken des ``evaluator``, siehe docs/adr/0005-metriken.md (B5, angepasst durch
ADR 0013): Label ``analysis`` je Analyse, anfangs nur ``source_comparison``. Nur der
Dienst ``serve`` startet den Endpunkt; ``once`` zählt nichts nach außen (A5)."""

from prometheus_client import Counter, Gauge, Histogram

RUNS = Counter(
    "pipeline_evaluation_runs",
    "Auswertungen je Analyse und Ergebnis",
    ["analysis", "result"],
)
DURATION = Histogram(
    "pipeline_evaluation_duration_seconds",
    "Dauer einer Auswertung (ein Boot beim Abgleich)",
    ["analysis"],
    # 1 s bis 30 min (ADR 0005, A3); ein Boot von wenigen Stunden braucht unter 1 s.
    buckets=(0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1800),
)
PENDING = Gauge(
    "pipeline_evaluation_pending",
    "Einheiten ohne Ergebnis für ihren aktuellen Datenstand (beim Abgleich: Boots)",
    ["analysis"],
)
LAST_CYCLE = Gauge(
    "pipeline_evaluation_last_cycle_timestamp_seconds",
    "Ende des letzten vollständigen Durchlaufs (Unix-Sekunden); vor dem ersten der Start",
)


def init(analysis: str) -> None:
    """Zeitreihen mit 0 anlegen, damit Grafana und Alarme sie vor dem ersten Ereignis sehen."""
    for result in ("ok", "error"):
        RUNS.labels(analysis=analysis, result=result)
    DURATION.labels(analysis=analysis)
    PENDING.labels(analysis=analysis).set(0)
