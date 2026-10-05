"""Einstellungen der Pipeline als Konstanten, siehe docs/adr/0004-logging.md (E2).

Eine Änderung erfordert einen neuen Build des Images. Netzwerk (Hosts, Ports) und
DB-Zugangsdaten stehen nicht hier, sie kommen aus Umgebungsvariablen.
"""

from typing import Any

# Level der eigenen Logger (pipeline.*).
LOG_LEVEL = "INFO"

# Level aller übrigen Logger (psycopg, paho-mqtt, watchdog, …).
LOG_LEVEL_LIBS = "WARNING"

# Dauert ein Ausfall der DB-Verbindung so lange, wird er einmal als ERROR geloggt (D3).
DB_OUTAGE_ERROR_AFTER_S = 180

# Neuverbinden mit der DB: Pause wächst von MIN bis MAX (alle Dienste).
DB_RECONNECT_MIN_S = 1.0
DB_RECONNECT_MAX_S = 30.0

# --- MQTT-Ingestor (docs/adr/0006-mqtt-ingest.md, docs/plan-mqtt-ingest.md) ----------

# Feste Client-ID: Der Broker hält die Session über Neustarts. Es darf nur ein Ingestor
# laufen; ein zweiter mit derselben ID übernimmt die Session (Reason Code 142).
MQTT_CLIENT_ID = "pipeline-ingestor"
MQTT_SUBSCRIPTION = "thesis/+/#"
MQTT_KEEPALIVE_S = 30
MQTT_SESSION_EXPIRY_S = 7 * 24 * 3600
# Höchstens so viele unbestätigte Nachrichten stellt der Broker zu (zweimal die Batchgröße).
MQTT_RECEIVE_MAXIMUM = 2000
MQTT_RECONNECT_MIN_S = 1
MQTT_RECONNECT_MAX_S = 60

# Micro-Batches: spätestens nach INGEST_MAX_DELAY_S oder INGEST_MAX_BATCH Nachrichten.
INGEST_MAX_BATCH = 1000
INGEST_MAX_DELAY_S = 1.0
# Geordnetes Beenden: Docker schickt nach 10 s SIGKILL.
INGEST_STOP_TIMEOUT_S = 8.0
INGEST_DISCONNECT_WAIT_S = 2.0
# Schema-, Rechte- oder Programmfehler beim Schreiben: Pausen zwischen den Versuchen,
# danach beendet sich der Dienst (plan-mqtt-ingest.md, 4.5).
INGEST_FATAL_RETRY_PAUSES_S = (1.0, 2.0, 4.0, 8.0, 16.0)

# Verbindungen zur DB: Ein pausierter oder weggebrochener Server soll nicht unbegrenzt
# blockieren (TCP-Keepalive und Grenze für unbestätigte Daten, libpq-Parameter).
DB_CONNECT_OPTIONS: dict[str, Any] = {
    "connect_timeout": 5,
    "keepalives": 1,
    "keepalives_idle": 10,
    "keepalives_interval": 5,
    "keepalives_count": 3,
    "tcp_user_timeout": 30_000,
}
