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

# --- processor (docs/plan-processor.md, Abschnitt 10) -----------------------------------

# Advisory-Lock: nur ein processor; der Neuaufbau nimmt dieselbe Sperre (P6, P15).
# Verschieden von pipeline.migrate.LOCK_ID (Migrationen).
PROCESSOR_LOCK_ID = 2026_1006
# Höchstens so viele Nachrichten pro Batch und Transaktion (P5).
PROCESSING_MAX_BATCH = 1000
# Takt der Abholung, wenn der letzte Batch nicht voll war (P3).
PROCESSING_POLL_S = 1.0
# Fenster der Abholabfrage: ts_received >= now() - W (P2); auch Untergrenze der Suche
# nach der ersten Kopie (P7).
PROCESSING_WINDOW_S = 600
# Abstand der vollen Durchläufe (zusätzlich beim Start und nach jedem Neuverbinden).
PROCESSING_SWEEP_INTERVAL_S = 3600
# Belegte Sperre: so oft erneut versuchen.
PROCESSING_LOCK_RETRY_S = 10.0
# Geordnetes Beenden: Docker schickt nach 10 s SIGKILL.
PROCESSING_STOP_TIMEOUT_S = 8.0
# Schema-, Rechte- oder Programmfehler: Pausen zwischen den Versuchen, danach Ende.
PROCESSING_FATAL_RETRY_PAUSES_S = (1.0, 2.0, 4.0, 8.0, 16.0)
# Länge von raw_processing.error; längere Meldungen werden gekürzt.
PROCESSING_ERROR_MAX_LEN = 500

# --- SD-Importer (docs/adr/0012-sd-importer.md, docs/plan-sd-import.md, 8) -------------

# Überwachter Ordner und Archiv im Container; die Pfade müssen zu den Volumes des
# Dienstes sd-importer in compose.yaml passen.
SD_INBOX_DIR = "/data/sd_inbox"
SD_ARCHIVE_DIR = "/data/archive"
# Unterordner der Inbox für Dateien, deren Hash schon in imports steht (ADR 0012, C2).
SD_KNOWN_DIR = "known"
# Angenommen werden nur Dateien mit dieser Endung (D1); eine Datei, die gerade kopiert
# wird, trägt die Endung SD_PARTIAL_SUFFIX und wird übergangen (B2).
SD_SUFFIX = ".jsonl"
SD_PARTIAL_SUFFIX = ".part"
# Fertig kopiert: Größe und mtime so lange unverändert (B2).
SD_STABLE_S = 10.0
# Abstand der vollen Scans der Inbox, als Sicherheitsnetz neben den Ereignissen (B1).
SD_POLL_S = 30.0
# Blockgröße beim Lesen einer Datei.
SD_READ_BLOCK_B = 1024 * 1024
# Zeilen je COPY und Savepoint; ein abgelehnter Block wird halbiert (E1).
SD_COPY_BLOCK = 1000
# Hex-Zeichen des Hashes im Namen der Archivdatei (C3).
SD_HASH_PREFIX_LEN = 12
# Geordnetes Beenden: Docker schickt nach 10 s SIGKILL.
SD_STOP_TIMEOUT_S = 8.0
# Schema-, Rechte- oder Programmfehler: Pausen zwischen den Versuchen, danach Ende.
SD_FATAL_RETRY_PAUSES_S = (1.0, 2.0, 4.0, 8.0, 16.0)
# Die CLI versucht es bei nicht erreichbarer DB so oft, dann Exit 1 (plan-sd-import.md, 6).
SD_CLI_DB_ATTEMPTS = 3

# --- Befehle an die Picos (docs/adr/0011-befehls-bridge.md) ----------------------------

# Feste Client-ID der Bridge; ohne persistente Session, sie liest nichts (D-1).
CMD_BRIDGE_MQTT_CLIENT_ID = "pipeline-cmd-bridge"
CMD_MQTT_KEEPALIVE_S = 30
# So lange wartet ein Publish auf das PUBACK, danach gilt er als fehlgeschlagen.
CMD_PUBLISH_TIMEOUT_S = 5.0

# --- evaluator (docs/adr/0013-abgleich-mqtt-sd.md, docs/plan-abgleich.md, 8) -----------

# Abstand der Durchläufe; einer läuft zusätzlich direkt nach dem Start (B).
EVAL_INTERVAL_S = 4 * 3600
# Ausgaben der Auswertung im Container; muss zum Volume des Dienstes evaluator passen.
EVAL_EXPORT_DIR = "/data/exports"
# Unterordner der Details des Abgleichs (D).
EVAL_COMPARISON_SUBDIR = "abgleich"
# Länge von source_comparisons.error; längere Meldungen werden gekürzt.
EVAL_ERROR_MAX_LEN = 500
