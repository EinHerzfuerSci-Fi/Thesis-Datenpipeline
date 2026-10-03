"""Gemeinsame Prometheus-Metriken der Dienste, siehe docs/adr/0005-metriken.md.

Namen: Präfix ``pipeline_`` + Bereich, Basiseinheiten im Namen, ``_total`` für Zähler
(``prometheus_client`` hängt ``_total`` und ``_info`` selbst an). Nur Labels mit
begrenzten Werten, kein ``device_id``, kein ``error_code``. Die Metriken der einzelnen
Dienste liegen in deren Paketen.
"""

from prometheus_client import Counter, Gauge, Info, start_http_server

from pipeline.common.version import pipeline_version

LOG_MESSAGES = Counter("pipeline_log_messages", "Log-Meldungen je Level", ["level"])

BUILD = Info("pipeline_build", "Version des laufenden Dienstes")

DB_CONNECTED = Gauge(
    "pipeline_db_connected",
    "Verbindung zur Datenbank steht (1) oder nicht (0)",
    ["database"],
)
DB_OUTAGES = Counter("pipeline_db_outages", "Ausfälle der DB-Verbindung", ["database"])


def start_metrics_server(port: int) -> None:
    """Endpunkt ``/metrics`` auf ``port`` starten (``METRICS_PORT``) und die Version setzen."""
    BUILD.info({"version": pipeline_version()})
    start_http_server(port)
