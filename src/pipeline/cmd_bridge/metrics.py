"""Metriken der Befehls-Bridge, siehe docs/adr/0005-metriken.md und
docs/adr/0011-befehls-bridge.md (Aufbau). Kein ``device_id`` als Label (ADR 0005, A2)."""

from prometheus_client import Counter, Gauge

ACTS = ("start", "stop")
RESULTS = ("sent", "no_active_run", "error")
STATUSES = ("200", "400", "401", "503")

REQUESTS = Counter(
    "pipeline_cmd_requests", "Anfragen an POST /commands je HTTP-Status", ["status"]
)
COMMANDS = Counter(
    "pipeline_cmd_commands", "Befehle je Aktion und Ergebnis", ["act", "result"]
)
SESSIONS = Counter("pipeline_cmd_sessions", "Neue Sessions je Ergebnis", ["result"])
CONNECTED = Gauge(
    "pipeline_cmd_mqtt_connected", "Verbindung zum Broker steht (1) oder nicht (0)"
)

# Alle Kombinationen von Anfang an mit 0, damit increase() den ersten Wert sieht.
for _status in STATUSES:
    REQUESTS.labels(status=_status)
for _act in ACTS:
    for _result in RESULTS:
        COMMANDS.labels(act=_act, result=_result)
for _result in ("sent", "error"):
    SESSIONS.labels(result=_result)
