"""Metriken des SD-Importers, siehe docs/adr/0005-metriken.md (B3, angepasst durch
ADR 0012). Nur der Dienst ``serve`` startet den Endpunkt; die CLI zählt nichts (A5)."""

from prometheus_client import Counter, Gauge, Histogram

from pipeline.sd_import.core import ImportResult

IMPORTS = Counter("pipeline_sd_imports", "Importierte Dateien je Ergebnis", ["status"])
LINES = Counter("pipeline_sd_lines", "Angelandete Zeilen")
DECODE_NOTES = Counter("pipeline_sd_decode_notes", "Angelandete Zeilen mit decode_note")
LINES_SKIPPED = Counter("pipeline_sd_lines_skipped", "Übersprungene leere Zeilen")
FALLBACK_LINES = Counter(
    "pipeline_sd_fallback_lines", "Ersatzzeilen (Base64), weil die DB eine Zeile ablehnte"
)
IMPORT_DURATION = Histogram(
    "pipeline_sd_import_duration_seconds",
    "Dauer eines Imports je Datei (Archiv und Transaktion)",
    # 1 s bis 30 min (ADR 0005, A3): Dateien eines Tages bei 1 Hz dauern Sekunden.
    buckets=(0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1800),
)
INBOX_FILES = Gauge(
    "pipeline_sd_inbox_files", "Wartende Dateien (*.jsonl) in der Inbox, ohne known/"
)


def count(result: ImportResult) -> None:
    """Ergebnis eines Imports zählen (nur im Dienst)."""
    IMPORTS.labels(status=result.status).inc()
    IMPORT_DURATION.observe(result.duration_s)
    if result.status == "landed":
        LINES.inc(result.lines)
        DECODE_NOTES.inc(result.decode_notes)
        LINES_SKIPPED.inc(result.skipped)
        FALLBACK_LINES.inc(result.fallbacks)
