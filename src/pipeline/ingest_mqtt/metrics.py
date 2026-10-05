"""Metriken des MQTT-Ingestors, siehe docs/adr/0005-metriken.md (B2, angepasst durch
ADR 0006)."""

from prometheus_client import Counter, Gauge, Histogram

RECEIVED = Counter(
    "pipeline_mqtt_messages_received", "Empfangene Nachrichten je Art", ["kind"]
)
STORED = Counter(
    "pipeline_mqtt_messages_stored", "In raw_messages geschriebene Nachrichten"
)
STORE_FAILURES = Counter(
    "pipeline_mqtt_store_failures", "Gescheiterte Schreibversuche (werden wiederholt)"
)
DECODE_NOTES = Counter("pipeline_mqtt_decode_notes", "Nachrichten mit decode_note")
STORE_DURATION = Histogram(
    "pipeline_mqtt_store_duration_seconds",
    "Empfang bis Commit je Nachricht",
    # Fein um die Batch-Frist (1 s), wo die meisten Werte liegen.
    buckets=(0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 0.75, 1, 1.25, 1.5, 2, 3, 5, 10),
)
CONNECTED = Gauge(
    "pipeline_mqtt_connected", "Verbindung zum Broker steht (1) oder nicht (0)"
)
RECONNECTS = Counter("pipeline_mqtt_reconnects", "Neuverbindungen zum Broker")
SESSIONS_LOST = Counter(
    "pipeline_mqtt_sessions_lost", "Neuverbindungen mit session_present = false"
)
QUEUE = Gauge("pipeline_mqtt_queue_messages", "Füllstand der Queue zum Writer-Thread")
BATCH = Histogram(
    "pipeline_mqtt_batch_messages",
    "Nachrichten pro Batch",
    buckets=(1, 2, 5, 10, 20, 50, 100, 200, 500, 1000),
)
UNACKED_OLDEST = Gauge(
    "pipeline_mqtt_unacked_oldest_seconds",
    "Alter der ältesten empfangenen, noch nicht bestätigten Nachricht",
)
