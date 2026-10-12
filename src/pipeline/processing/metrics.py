"""Metriken des processor, siehe docs/adr/0005-metriken.md (B4) und
docs/plan-processor.md 8.1 (O2: Batch-Metriken statt Dauer pro Nachricht; O9:
``rebuild_active``)."""

from collections.abc import Iterable
from datetime import UTC, datetime

from prometheus_client import Counter, Gauge, Histogram

from pipeline.processing.rows import Outcome, RawRow

# Werte des Labels kind; alles andere wird "unknown" (begrenzte Labels, ADR 0005 A2).
KINDS = frozenset(
    {
        "data",
        "tele",
        "alert",
        "err",
        "log",
        "ack",
        "info",
        "run",
        "status",
        "cmd",
        "session",
        "annotation",
        "tag",
    }
)
SOURCES = ("mqtt", "sd")

MESSAGES = Counter(
    "pipeline_processing_messages",
    "Verarbeitete Nachrichten je Art, Quelle, Ergebnis und Fehlerstufe",
    ["kind", "source", "result", "error_stage"],
)
BATCH_DURATION = Histogram(
    "pipeline_processing_batch_duration_seconds",
    "Verarbeiten und Schreiben eines Batches (inkl. Halbieren)",
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)
BATCH_MESSAGES = Histogram(
    "pipeline_processing_batch_messages",
    "Nachrichten pro Batch",
    buckets=(1, 2, 5, 10, 20, 50, 100, 200, 500, 1000),
)
LAG = Histogram(
    "pipeline_processing_lag_seconds",
    "Empfang (ts_received) bis Commit der Stand-Zeile",
    ["source"],
    buckets=(0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800, 3600),
)
BACKLOG_MESSAGES = Gauge(
    "pipeline_processing_backlog_messages", "Unverarbeitete Nachrichten", ["source"]
)
BACKLOG_OLDEST = Gauge(
    "pipeline_processing_backlog_oldest_seconds",
    "Alter der ältesten unverarbeiteten Nachricht (beim Abruf berechnet)",
    ["source"],
)
HALTED = Gauge(
    "pipeline_processing_halted", "Verarbeitung nach einem Trigger-Fehler angehalten (1)"
)
REBUILD_ACTIVE = Gauge(
    "pipeline_processing_rebuild_active",
    "Durchlauf nach einem Neuaufbau läuft (1); Verzugs-Alarme schweigen (O9)",
)
SD_IMPORTS_COMPLETED = Counter(
    "pipeline_sd_imports_completed", "Abgeschlossene SD-Importe", ["status"]
)


def kind_label(kind: str | None) -> str:
    return kind if kind in KINDS else "unknown"


def count(outcomes: Iterable[tuple[RawRow, Outcome]], committed: datetime) -> None:
    """Nach dem Commit: Zähler je Nachricht und Lag Empfang → verarbeitet."""
    for raw, o in outcomes:
        MESSAGES.labels(
            kind=kind_label(o.kind),
            source=raw.source,
            result=o.result,
            error_stage=o.error_stage or "",
        ).inc()
        LAG.labels(source=raw.source).observe(
            (committed - raw.ts_received).total_seconds()
        )


class Backlog:
    """Stand der unverarbeiteten Nachrichten je Quelle für die Gauges (P4).

    Das Alter berechnet ``set_function`` erst beim Abruf: Hängt der processor, wächst es
    weiter, statt stehen zu bleiben."""

    def __init__(self) -> None:
        self.count: dict[str, int] = dict.fromkeys(SOURCES, 0)
        self.oldest: dict[str, datetime | None] = dict.fromkeys(SOURCES)
        for source in SOURCES:
            BACKLOG_MESSAGES.labels(source=source).set_function(
                lambda s=source: self.count[s]
            )
            BACKLOG_OLDEST.labels(source=source).set_function(
                lambda s=source: self.age(s)
            )

    def age(self, source: str) -> float:
        oldest = self.oldest[source]
        return 0.0 if oldest is None else (datetime.now(UTC) - oldest).total_seconds()

    def set(self, rows: Iterable[tuple[str, int, datetime]]) -> None:
        """Aus einem Aggregat ``(source, count, min(ts_received))``; fehlende Quellen
        haben nichts Unverarbeitetes."""
        self.count = dict.fromkeys(SOURCES, 0)
        self.oldest = dict.fromkeys(SOURCES)
        for source, n, oldest in rows:
            self.count[source] = n
            self.oldest[source] = oldest

    def processed(self, raws: Iterable[RawRow]) -> None:
        """Im Durchlauf: herunterzählen; ältestes Offenes je Quelle ist ungefähr das
        zuletzt verarbeitete (Sortierung nach ts_received)."""
        for raw in raws:
            left = max(self.count[raw.source] - 1, 0)
            self.count[raw.source] = left
            self.oldest[raw.source] = raw.ts_received if left else None
