# Plan: MQTT-Ingestor

Stand: 2026-10-05
Status: umgesetzt (2026-10-05), alle Schritte; Schritt 12 (ACLs) nach [ADR 0007](adr/0007-mqtt-zugriff.md), siehe [Abschnitt 11](#11-stand-der-umsetzung)
Basis: [ADR 0003](adr/0003-ingest-elt.md) (ELT), [ADR 0004](adr/0004-logging.md) (Logging, `ingest_events`), [ADR 0005](adr/0005-metriken.md) (Metriken), [ADR 0006](adr/0006-mqtt-ingest.md) (Messungen und Aufbau, angenommen), `datenspec` v0.3.0

## 1. Ziel

Der MQTT-Ingestor (`src/pipeline/ingest_mqtt/`, Dienst `ingestor`, Rolle `ingestor`) speichert **jede** Nachricht unter `thesis/#` unverändert in `raw_messages` und bestätigt sie dem Broker erst, wenn sie committet ist. Er parst nichts und schreibt keine Datentabellen; das macht der `processor` (ADR 0003).

| Anforderung | Quelle |
|---|---|
| jede Nachricht in `raw_messages`, auch Duplikate, retained Zustellungen und unlesbare | ADR 0001, A4; architecture.md §4.4 |
| `ts_received`, `topic`, `mqtt_dup`, `mqtt_retained`, `decode_note` | ADR 0002, `raw_messages` |
| keine bestätigte Nachricht, die nicht in der DB steht | ADR 0006, I3 |
| Netzwerkthread nimmt nur entgegen, Writer-Thread schreibt in Micro-Batches mit `COPY` | ADR 0006, I2, I4, I5 |
| `ingest_events`: `start`, `stop`, `connected` (`session_present`), `disconnected` | ADR 0004, G2 |
| Logging (JSON, Ereignisse aus D2), Metriken (B2) | ADR 0004, ADR 0005 |
| geordnetes Beenden bei SIGTERM | ADR 0004, Anforderungen an die Umsetzung |

Erwartetes Ergebnis (Abnahme, Messwerte des ETL-Prototyps als obere Schranke): bei 30 Nachrichten/s höchstens ~4 % eines Kerns für Ingestor und DB, Rückstau-Abbau ≥ ~1.800 Nachrichten/s, Latenz bis zur DB ~0,5 s Median, p95 ~1 s, kein Verlust.

**Nicht Teil dieses Plans** (gehören zum `processor`): Validierung mit `datenspec`, Abbildung auf `measurements`/`tcs_captures`/…, Platzhalter, Zeitanker, Zustand der Messreihen. Einen Timeout-Job für `aborted` gibt es nirgends mehr; das berechnet die View `runs_current` (ADR 0003, G).

**Schon erledigt:** `datenspec` auf v0.3.0, `schemas/v3/`, `docs/spec-aenderungen.md` geleert. Die Rolle `ingestor` hat alle nötigen Rechte (Abschnitt 5).

## 2. Modulschnitt

### 2.1 `src/pipeline/common/` (geteilt)

| Datei | Inhalt | genutzt von |
|---|---|---|
| `topics.py` (neu) | `classify(topic: str) -> TopicInfo` mit `kind` (`data`, `tele`, `alert`, …, `unknown`), `device_id` (oder `None`), `sender` (`pico`/`laptop`); gebaut aus den Vorlagen in `datenspec.topics.TOPICS` | Ingestor (`device_id`, Label `kind`), `processor` (Zuordnung Topic → Typ) |
| `decode.py` (neu) | `decode_payload(raw: bytes) -> Decoded(text, note)`: UTF-8 streng; ungültige Folgen → U+FFFD, NUL-Bytes entfernen, `note` beschreibt beides mit Anzahl; sonst `note = None` | Ingestor, SD-Importer (pro Zeile) |
| `raw_store.py` (neu) | `RawMessage` (Spalten von `raw_messages` ohne `id`) und `copy_raw_messages(conn, rows) -> int` per `COPY raw_messages (…) FROM STDIN` | Ingestor, SD-Importer |
| `lifecycle.py` (neu) | `install_stop_handlers() -> threading.Event` für SIGTERM und SIGINT (Windows: Strg+C) | alle Dienste |
| `config/pipeline.py` | neue Konstanten, Abschnitt 6 | |
| `db.py`, `log.py`, `metrics.py`, `version.py`, `config/` | vorhanden: `connect()`, `DbOutage`, `setup_logging()`, `log_context()`, `bind_process_context()`, `start_metrics_server()` | |

### 2.2 `src/pipeline/ingest_mqtt/`

| Datei | Inhalt |
|---|---|
| `__main__.py` | `setup_logging()`, Settings laden (`NetworkSettings`, `RawDbSettings`), `ingest_run_id` erzeugen und per `bind_process_context()` binden, Startmeldung mit Version, `start_metrics_server()`, `IngestService(...).run()`; Exit-Code 0 bei geordnetem Stopp |
| `received.py` | `Received` (frozen dataclass, `slots`): `topic`, `payload: bytes`, `ts_received` (UTC, im Callback), `dup`, `retained`, `mid`, `qos`, `connection` (Nummer der Verbindung, I3). Die Queue enthält `Received` und `IngestEvent` |
| `receiver.py` | `MqttReceiver`: paho-Client (MQTT v5, `manual_ack=True`, feste Client-ID, `clean_start=False`, `SessionExpiryInterval`, `ReceiveMaximum`), `enable_logger()`; `on_connect` (abonnieren, Verbindungsnummer erhöhen, Ereignis), `on_disconnect` (Ereignis), `on_message` (nur `Received` in die Queue); `ack(items)` bestätigt nur Nachrichten der aktuellen Verbindung |
| `batching.py` | `collect_batch(queue, max_batch, max_delay, clock) -> list[Received]`: erste Nachricht abwarten, alles Wartende mitnehmen, dann höchstens bis zur Frist auf neue warten (ADR 0006, I4; Frist ab der ersten Nachricht **dieses** Batches, nicht ab ihrem Empfang) |
| `rows.py` | `to_raw_message(received) -> RawMessage` mit `classify()` und `decode_payload()` |
| `writer.py` | `Writer` (Thread): Schleife `collect_batch` → `to_raw_message` → Transaktion mit `copy_raw_messages` und den Ereignissen des Batches (`ingest_events`) → Commit → `receiver.ack()` → Metriken; Neuverbindung mit `DbOutage`; Fehlerbehandlung aus Abschnitt 4; `drain()` für den Stopp |
| `events.py` | `IngestEvent` (`ts`, `event`, `reason`, `session_present`) und `insert_events(conn, events)`. Die Callbacks legen `IngestEvent` mit `ts = datetime.now(UTC)` in **dieselbe** Queue wie die Nachrichten; der Writer schreibt sie mit explizitem `ts` in der Transaktion des Batches (F1). `start` schreibt der Hauptthread direkt, `stop` der Writer nach `drain()` |
| `metrics.py` | Metriken aus ADR 0005, B2, plus Queue-Füllstand (und ggf. F5) |
| `service.py` | `IngestService`: DB verbinden, `start`, MQTT verbinden, Threads starten, auf Stopp warten, geordnet beenden (4.4) |

Der Writer bekommt Speicher- und Ack-Funktion sowie Uhr injiziert, damit Batch-Bildung, Fehlerbehandlung und Ack-Regeln ohne Broker und DB testbar sind.

### 2.3 Was der SD-Importer teilt

`decode.py`, `raw_store.py` (mit `import_id`, `line_no`, ohne MQTT-Felder), `lifecycle.py`, `db.py`/`DbOutage`, Logging, Konfiguration. `topics.py` braucht er nicht (SD-Zeilen haben kein Topic).

## 3. Abbildung auf `raw_messages`

Für **jede** Nachricht eine Zeile:

| Spalte | Wert |
|---|---|
| `ts_received` | `datetime.now(UTC)` im `on_message`-Callback |
| `source` | `mqtt` |
| `topic` | `msg.topic` (ist das Topic kein gültiges UTF-8, mit Ersetzung dekodiert und in `decode_note` vermerkt) |
| `device_id` | aus dem Topic nach der Tabelle unten; nur wenn das Segment `^[0-9a-f]{16}$` erfüllt (sonst würde die Domain `device_id_t` den ganzen Batch scheitern lassen) |
| `import_id`, `line_no` | `NULL` |
| `mqtt_dup` | `msg.dup` |
| `mqtt_retained` | `msg.retain`: `true` bei einer retained Zustellung (beim Abonnieren) |
| `payload` | `decode_payload(msg.payload).text` |
| `decode_note` | `decode_payload(...).note` |

| Topic | `kind` (Label) | `device_id` | Besonderheit |
|---|---|---|---|
| `thesis/<dev>/data`, `tele`, `err`, `log`, `info`, `run` | wie Topic | `<dev>` | `info` retained |
| `thesis/<dev>/alert/<alarm_id>` | `alert` | `<dev>` | retained, ein Sub-Topic pro Alarm |
| `thesis/<dev>/status` | `status` | `<dev>` | Klartext `online`/`offline`, retained, Last Will; wird wie jede andere Nachricht gespeichert |
| `thesis/<dev>/cmd/ack` | `ack` | `<dev>` | |
| `thesis/<dev>/cmd` | `cmd` | `NULL` (F4) | Absender ist der Laptop; das Ziel steckt im Topic, der `processor` liest es dort. So zählt ein Befehl an einen ausgeschalteten Pico nicht als `last_seen` |
| `thesis/all/cmd` | `cmd` | `NULL` | Ziel „alle“ |
| `thesis/laptop/session`, `annotation`, `tag` | wie Topic | `NULL` | `dev` von `tag`/`annotation` steht im Payload, das liest erst der `processor` |
| alles andere unter `thesis/` | `unknown` | `NULL` | gespeichert; der `processor` setzt `ignored` |

**Retained Nachrichten:** Abonniert wird bei jeder Verbindung (`on_connect`), auch bei `session_present = true`. Der Broker stellt dann `info`, `alert/…` und `status` erneut zu, mit `mqtt_retained = true` (architecture.md §4.1). Das ist gewollt: Nach einem Ausfall ist der aktuelle Zustand sofort da; Duplikate erkennt der `processor`.

## 4. Ablauf und Fehlerbehandlung

### 4.1 Normalbetrieb

1. **Start:** DB verbinden (mit Backoff, siehe 4.2), `start` in `ingest_events`, Metrik-Server, MQTT verbinden, `loop_start()`, Writer-Thread starten.
2. **Empfang** (paho-Netzwerkthread): `on_message` baut `Received` und legt es in die Queue. Kein Parsen, keine DB.
3. **Writer:** `collect_batch` (≤ 1 s, ≤ 1000) → `to_raw_message` → eine Transaktion: `COPY` → Commit → `ack()` für alle Nachrichten der aktuellen Verbindung → Metriken.

### 4.2 Fehlerfälle

| Fall | Verhalten | Log (ADR 0004) |
|---|---|---|
| DB nicht erreichbar oder ohne Ressourcen (Klassen in 4.5) | Rollback/Schließen, neu verbinden mit Backoff (1 s … 30 s), **denselben** Batch erneut schreiben, nichts bestätigen, unbegrenzt. Der Broker hält den Rest (`Receive Maximum` begrenzt, was im Ingestor aufläuft). | `DbOutage`: WARNING, nach 3 min ERROR, Erholung INFO |
| Commit-Ausgang unbekannt (Verbindung reißt beim Commit) | wie oben; der Batch kann doppelt in `raw_messages` landen, der `processor` erkennt die Kopien | wie oben |
| Broker-Verbindung weg | paho verbindet selbst neu (`reconnect_delay_set`); Verbindungsnummer erhöht sich; Nachrichten früherer Verbindungen werden geschrieben, aber nicht bestätigt (ADR 0006, I3) | WARNING je Versuch; `session_present = false` → WARNING |
| Eine Zeile verletzt eine Bedingung von `raw_messages` | sollte durch `decode_payload` und die Prüfung von `device_id` nicht vorkommen. Rollback, Batch halbieren (Reihenfolge innerhalb der Hälften bleibt erhalten), bis die Nachricht gefunden ist; dann **Ersatzzeile** (F3): `device_id = NULL`, `payload` = Base64 der Originalbytes, `decode_note` = `Ersatzzeile: <Grund> (SQLSTATE <Code>)`. Bestätigt wird erst, wenn alle Teile committet sind, in Empfangsreihenfolge. Scheitert auch die Ersatzzeile, CRITICAL und Ende ohne Ack | ERROR mit Stacktrace; CRITICAL beim Ende |
| Ein Ereignis für `ingest_events` lässt sich nicht schreiben | Ereignisse stehen im Batch in einem eigenen Savepoint vor dem `COPY`; scheitert er, wird das Ereignis verworfen und der Batch weitergeschrieben. Nachrichten werden nie wegen eines Ereignisses zurückgehalten | ERROR mit Stacktrace |
| Schema-, Rechte- oder eigener Programmfehler (Klassen in 4.5) | nichts bestätigen; bis zu **5 Versuche** mit 1, 2, 4, 8, 16 s Pause (~30 s), dann CRITICAL und Ende mit Exit 1. Docker startet neu; solange der Fehler besteht, hält der Broker die Nachrichten | ERROR je Versuch, zuletzt CRITICAL |
| Session von anderer Instanz übernommen (Reason Code 142 in `on_disconnect`) | **nicht** neu verbinden; CRITICAL und Ende mit Exit 1. Die neuere Instanz behält die Session. Startet Docker den Compose-Dienst neu, übernimmt er sie zurück, und die andere Instanz beendet sich ebenso; es bleibt bei einem Ingestor, statt dass sich zwei endlos abwechseln | CRITICAL „Session von anderer Instanz übernommen“ |

### 4.3 Bestätigung

- Jede `Received` trägt die Nummer der Verbindung, auf der sie kam. `on_connect` und `on_disconnect` zählen die Nummer **unter einer Sperre** hoch; `ack()` prüft und sendet unter derselben Sperre. Sonst könnte paho zwischen Prüfung und `client.ack()` neu verbinden, und ein PUBACK mit alter Packet-ID ginge über die neue Verbindung.
- Bestätigt werden nur Nachrichten der aktuellen Verbindung; ältere stellt der Broker nach dem Wiederverbinden mit DUP-Flag erneut zu.
- PUBACKs gehen **in Empfangsreihenfolge** (MQTT v5, 4.6), erst nach dem Commit. Der Netzwerkthread läuft weiter und verschickt sie.

### 4.4 Beenden (SIGTERM/SIGINT)

1. Stopp-Event gesetzt; der Writer beendet den laufenden Batch (Commit, Ack).
2. Der Writer schreibt, was **jetzt** in der Queue liegt, in Batches und bestätigt es (`drain()`).
3. `client.disconnect()` (normaler Grund; die Session bleibt wegen `SessionExpiryInterval`); warten, bis `on_disconnect` kam (höchstens 2 s). Dessen `disconnected` landet in der Queue; das Log meldet INFO „Verbindung getrennt“, nicht die WARNING für unerwartete Trennungen.
4. Der Writer schreibt den Rest der Queue (Nachrichten, die nach Schritt 2 kamen, ohne Ack; das `disconnected`) und als **letztes Ereignis** `stop`, in einer Transaktion.
5. `loop_stop()`, Exit 0.

So steht in `ingest_events` immer `disconnected` vor `stop`, und `ingest_connections` klassifiziert einen geordneten Stopp als `disconnected` statt als `lost`. Nachrichten aus Schritt 4 sind gespeichert, aber nicht bestätigt; der Broker stellt sie beim nächsten Start erneut zu (Duplikat). Ist die DB beim Stopp weg, wartet der Ingestor höchstens bis kurz vor dem SIGKILL von Docker (Standard 10 s, Konstante `INGEST_STOP_TIMEOUT_S = 8`), bestätigt nichts und beendet sich; der Broker hält alles.

### 4.5 Einordnung der Ausnahmen

| Ausnahme | Bedeutung | Verhalten (4.2) |
|---|---|---|
| `psycopg.OperationalError` (Verbindung weg, `AdminShutdown`, Timeout; auch SQLSTATE-Klasse 53 `DiskFull`, `OutOfMemory`, `TooManyConnections`) | vorübergehend; Klasse 53 löst sich nicht durch Neuverbinden, aber durch Eingreifen von außen | neu verbinden, unbegrenzt wiederholen |
| `psycopg.DataError`, `psycopg.IntegrityError` | eine Zeile passt nicht | halbieren, Ersatzzeile |
| `psycopg.ProgrammingError` (z. B. `InsufficientPrivilege`, `UndefinedTable`, `UndefinedColumn`), `psycopg.NotSupportedError`, `psycopg.InternalError` | Schema, Rechte oder Bug; trifft jeden Batch | 5 Versuche, dann Ende |
| jede andere Ausnahme im Writer | Programmfehler | 5 Versuche, dann Ende |

## 5. Rechte

| Statement | Recht | vorhanden (`006_grants.sql`) |
|---|---|---|
| `COPY raw_messages (…) FROM STDIN` | `INSERT` auf `raw_messages` | ✅ |
| `INSERT INTO ingest_events …` | `INSERT` auf `ingest_events` | ✅ |
| Identity-Spalten (`raw_messages.id`, `ingest_events.id`) | kein eigenes Sequenzrecht nötig; zusätzlich `USAGE` per Default Privileges | ✅ (geprüft 2026-09-30 mit der Rolle `ingestor`) |
| temporäre Tabellen, `UPDATE`, Datentabellen | nicht nötig (ELT) | – |

**Keine neue Migration nötig.**

## 6. Konfiguration

| Was | Wo | Wert (Vorschlag) |
|---|---|---|
| `MQTT_HOST`, `MQTT_PORT`, `RAW_DB_HOST`, `RAW_DB_PORT`, `METRICS_PORT` | `NetworkSettings` (Umgebung, `compose.yaml`) | vorhanden |
| `RAW_DB_NAME`, `RAW_DB_USER=ingestor`, `RAW_DB_PASSWORD` | `RawDbSettings` | vorhanden |
| `MQTT_CLIENT_ID` | `config/pipeline.py` | `pipeline-ingestor` |
| `MQTT_SUBSCRIPTION` | ebd. | `thesis/+/#` (QoS 1) |
| `MQTT_KEEPALIVE_S` | ebd. | 30 |
| `MQTT_SESSION_EXPIRY_S` | ebd. | 7 Tage |
| `MQTT_RECEIVE_MAXIMUM` | ebd. | 2000 (2 × `INGEST_MAX_BATCH`) |
| `MQTT_RECONNECT_MIN_S` / `_MAX_S` | ebd. | 1 / 60 |
| `INGEST_MAX_BATCH` / `INGEST_MAX_DELAY_S` | ebd. | 1000 / 1,0 |
| `INGEST_STOP_TIMEOUT_S` | ebd. | 8 |
| `INGEST_DISCONNECT_WAIT_S` | ebd. | 2 |
| `INGEST_FATAL_RETRIES` | ebd. | 5 (Pausen 1, 2, 4, 8, 16 s) |
| `DB_RECONNECT_MIN_S` / `_MAX_S` | ebd. (für alle Dienste) | 1 / 30 |

Konstanten wie in ADR 0004, E2 (Änderung = neuer Build). `compose.yaml` braucht keine Änderung; der Dienst `ingestor` ist mit Rolle, Passwort und Netzwerk schon angelegt.

## 7. Metriken und Logging

**Metriken** (ADR 0005, B2), alle in `ingest_mqtt/metrics.py`:

| Metrik | gesetzt |
|---|---|
| `pipeline_mqtt_messages_received_total{kind}` | im Writer beim Abbilden (`kind` aus `classify()`) |
| `pipeline_mqtt_messages_stored_total` | nach dem Commit, + Anzahl |
| `pipeline_mqtt_store_failures_total` | je gescheitertem Schreibversuch |
| `pipeline_mqtt_decode_notes_total` | je Nachricht mit `decode_note` |
| `pipeline_mqtt_store_duration_seconds` | je Nachricht: Commit − `ts_received`, Grenzen 1 ms … 10 s (F5) |
| `pipeline_mqtt_connected` | `on_connect` 1, `on_disconnect` 0 |
| `pipeline_mqtt_reconnects_total` | jedes `on_connect` nach dem ersten |
| `pipeline_mqtt_sessions_lost_total` | `on_connect` mit `session_present = false` nach dem ersten |
| `pipeline_mqtt_queue_messages` | Füllstand der Queue, vor jedem Batch |
| `pipeline_mqtt_batch_messages` (F5) | Histogram, Nachrichten pro Batch |
| `pipeline_mqtt_unacked_oldest_seconds` (F5) | Alter der ältesten empfangenen, noch nicht bestätigten Nachricht; vor jedem Batch und nach jedem Ack aktualisiert |
| `pipeline_db_connected{database="raw"}`, `pipeline_db_outages_total` | über `DbOutage` |

**Logging** (ADR 0004, D2): Start mit Version und Konfiguration, Stopp, Broker verbunden (`session_present`), `session_present = false` (WARNING), unerwartete Trennung (WARNING, `reason`), Trennung beim Stopp (INFO), Session übernommen (CRITICAL), gescheiterter Verbindungsversuch (WARNING), DB-Ausfall über `DbOutage`, Schema-/Programmfehler (ERROR, nach 5 Versuchen CRITICAL). Keine Zeile pro Nachricht. `ingest_run_id` per `bind_process_context()` in jeder Zeile, auch aus dem paho-Thread.

**Alarme** (ADR 0005, C2): Der Verzugs-Alarm sieht nur Nachrichten, die schon in `raw_messages` stehen; ein toter oder getrennter Ingestor fiele nicht auf. Deshalb drei Regeln für den Ingestor, aktiv ab Schritt 8:

| Regel | Bedingung | `for` |
|---|---|---|
| Ingestor nicht erreichbar | `up{job="pipeline", instance="ingestor:8000"} == 0` | 2 min |
| Ingestor ohne Broker | `pipeline_mqtt_connected == 0` | 2 min |
| Ingestor bestätigt nicht | `pipeline_mqtt_unacked_oldest_seconds > 60` | 1 min |

## 8. Offene Fragen

### 8.1 Entschieden (2026-10-05)

| # | Frage | Entscheidung |
|---|---|---|
| F1 | Wie kommen `connected`/`disconnected` aus dem paho-Thread in `ingest_events`? | Über die Queue des Writer-Threads, `ts` vom Ingestor im Callback, geschrieben in der Transaktion des nächsten Batches. ADR 0004, G2 ist angepasst. Verworfen: eigener Thread mit zweiter Verbindung und `ts DEFAULT now()` (Verlust bei DB-Ausfall, Schreib- statt Ereigniszeit, zwei Verbindungen auf einem Gauge); direkt im Callback (blockiert den Netzwerkthread) |
| F2 | Batch-Größe und Frist | 1000 Nachrichten / 1 s, wie gemessen |
| F3 | Was passiert mit einer Nachricht, die `raw_messages` trotz Dekodierung ablehnt? | Ersatzzeile (`device_id = NULL`, `payload` als Base64, `decode_note` mit Grund und SQLSTATE), dann bestätigen; scheitert auch das: CRITICAL und Ende ohne Ack. ADR 0002 (`decode_note`) ist angepasst |
| F4 | `device_id` bei `thesis/<dev>/cmd` | `NULL`; `device_id` nur bei Topics, die ein Pico sendet. ADR 0002 (`raw_messages.device_id`) ist angepasst |
| F5 | Zusätzliche Metriken | `pipeline_mqtt_batch_messages`, `pipeline_mqtt_unacked_oldest_seconds`; Grenzen von `pipeline_mqtt_store_duration_seconds` 1 ms … 10 s. ADR 0005 (A3, B2) ist angepasst |
| F7 | Integrationstests | Ingestor als Subprozess; die Logik testen Unit-Tests im Prozess |
| F6 | Broker-Konfiguration | `max_queued_messages 0`, `max_queued_bytes` 512 MiB; `max_inflight_messages` bleibt Standard (20, wirkt nicht auf den MQTT-v5-Ingestor); neu `persistent_client_expiration 7d` (räumt alte Sessions von Picos und Simulator-Geräten auf, verkürzt die 7 Tage des Ingestors nicht). Persistenz wählbar über `MQTT_PERSISTENCE` (`sqlite` Standard, `snapshot`, `none`), Konfiguration beim Start erzeugt (8.3) |

### 8.2 Offen

Keine. F8 (ADR 0006 annehmen): angenommen am 2026-10-05.

### 8.3 Broker-Konfiguration beim Start erzeugen (F6, Variante B)

Mosquitto liest nur seine eigene Datei und kennt keine Umgebungsvariablen. Deshalb erzeugt ein kleines Startskript die Konfiguration im Container:

| Teil | Inhalt |
|---|---|
| `infra/mosquitto/mosquitto.conf` | feste Einstellungen (Listener, Logging, `max_queued_*`, `persistent_client_expiration`, Zugriff), **ohne** Persistenz; für sich allein lauffähig (= keine Persistenz) |
| `infra/mosquitto/start.sh` | liest `MQTT_PERSISTENCE`, hängt die passenden Zeilen an eine Kopie der festen Datei (`/tmp/mosquitto.conf`), gibt die gewählte Variante aus und startet `mosquitto -c /tmp/mosquitto.conf`. Unbekannter Wert → Fehlermeldung, Exit 1. Nur `sh` (BusyBox) und Here-Documents, kein `envsubst` (fehlt im Image) |
| `compose.yaml` | Dienst `mosquitto`: Skript read-only einbinden, `command` auf das Skript, `environment: MQTT_PERSISTENCE: ${MQTT_PERSISTENCE:-sqlite}`; das Entrypoint-Skript des Images (Rechte auf `/mosquitto/data`) bleibt davor |
| `.env.example` | `MQTT_PERSISTENCE=sqlite` mit Kommentar |

| Wert | angehängte Zeilen |
|---|---|
| `sqlite` | `persistence_location /mosquitto/data/`, `global_plugin /usr/lib/mosquitto_persist_sqlite.so` |
| `snapshot` | `persistence true`, `persistence_location /mosquitto/data/` |
| `none` | nichts |

Folge für Tests: Fixtures, die nur `mosquitto.conf` einbinden (z. B. `simulator/tests/test_sim_mqtt.py`), laufen unverändert ohne Persistenz; der Test „Broker-Persistenz“ startet den Broker über das Skript. Ein Wechsel der Variante übernimmt keine Sessions (andere Datei im Volume).

Entschieden 2026-10-05: Standard `sqlite`; `none` ist erlaubt (schnelle lokale Läufe); einzige Variable ist `MQTT_PERSISTENCE`, alle übrigen Werte stehen fest in `mosquitto.conf`.

### 8.4 Annahmen, die vor dem Betrieb geprüft werden

| Annahme | Prüfung |
|---|---|
| Das SQLite-Plugin lädt mit `global_plugin` im Image 2.1.2 und übersteht einen Neustart | Integrationstest „Broker-Persistenz“ |
| paho verwirft beim Neuverbinden noch nicht gesendete PUBACKs der alten Verbindung | Quelltext von paho 2.1 und Test „Broker-Neustart bei unbestätigtem Batch“ |
| RAM des Brokers bei voller Warteschlange (512 MiB Nutzdaten plus Verwaltung) | Rückstau-Test mit `docker stats` |
| `client.ack()` aus dem Writer-Thread ist sicher | laut ADR 0006 gemessen; zusätzlich durch die Sperre aus 4.3 abgesichert |

### 8.5 Hinweise für den Plan des `processor`

- **Ersatzzeilen (F3)** erkennen (`decode_note` beginnt mit `Ersatzzeile:`) und mit `result = error`, `error_stage = mapping` und dem Grund aus `decode_note` ablegen, statt sie als JSON-Fehler der Base64-Payload zu melden.
- `raw_messages.device_id` ist bei Laptop-Topics und Befehlen `NULL` (F4); das Ziel eines Befehls und `dev` von `tag`/`annotation` liest der `processor` aus Topic bzw. Payload.

## 9. Tests

### 9.1 Unit-Tests (`tests/unit/`)

| Test | prüft |
|---|---|
| `test_topics.py` | jede Vorlage aus `datenspec.topics.TOPICS` → `kind`, `device_id`, `sender`; `thesis/all/cmd`, `thesis/laptop/*`, unbekannte Topics, ungültiges Geräte-Segment (Großbuchstaben, 15 Zeichen) → `device_id = None` |
| `test_decode.py` | gültiges UTF-8 unverändert, `note = None`; NUL-Bytes am Ende und in der Mitte; ungültige UTF-8-Folgen; beides zusammen; leere Payload; `status` als Klartext |
| `test_batching.py` | mit Fake-Uhr und Queue: Frist ab der ersten Nachricht, `max_batch`, leere Queue; **Rückstau-Regression**: 5000 wartende Nachrichten ergeben 5 Batches à 1000, nicht 5000 Einzel-Batches (Fehler des ersten Prototyps) |
| `test_ingest_rows.py` | `Received` → `RawMessage` für jede Zeile aus Abschnitt 3, inkl. DUP/RETAIN |
| `test_ingest_writer.py` | mit Fake-Speicher und Fake-Ack: PUBACKs in Empfangsreihenfolge, auch nach dem Halbieren; Verbindungswechsel zwischen Prüfung und Ack (Sperre); fehlerhaftes Ereignis blockiert die Nachrichten nicht; Einordnung der Ausnahmen nach 4.5, Ende nach 5 Versuchen; Ack nur nach Erfolg; Ack nur für die aktuelle Verbindung; Wiederholung desselben Batches nach `OperationalError`; Halbieren bis zur fehlerhaften Nachricht; Ersatzzeile (F3) und Ende, wenn auch sie scheitert; Ereignisse in der Queue werden mit ihrem `ts` geschrieben und überleben einen DB-Ausfall (F1); `drain()` beim Stopp; Metriken |

Beispielnachrichten: `examples/valid` und `examples/invalid` aus dem Schema-Repo (Tag v0.3.0). Sie sind nicht im installierten Paket `datenspec`; eine Auswahl wird nach `tests/fixtures/datenspec/` kopiert (mit Verweis auf den Tag). Dazu Bytes-Fälle von Hand. Die Validität spielt für den Ingestor keine Rolle; die Beispiele zeigen nur, dass auch ungültige Nachrichten unverändert gespeichert werden.

### 9.2 Integrationstests (`tests/integration/`, Marker `integration`)

Fixtures in `tests/integration/conftest.py`:

| Fixture | Inhalt |
|---|---|
| `raw_db` | TimescaleDB `2.30.1-pg18` per testcontainers, `pipeline.migrate raw` mit Test-Passwörtern (≥ 6 Zeichen) |
| `broker` | Mosquitto `2.1.2` mit `infra/mosquitto/mosquitto.conf` (wie `simulator/tests/test_sim_mqtt.py`) |
| `ingestor` | startet `python -m pipeline.ingest_mqtt` als Subprozess mit passender Umgebung; Hilfen `stop()` (SIGTERM), `kill()` (SIGKILL) |
| `publish` | paho-Client, QoS 1, für Testnachrichten |

| Test | Ablauf | erwartet |
|---|---|---|
| alles gespeichert | 100 Nachrichten über alle Topics aus Abschnitt 3, auch unbekannt und Klartext | 100 Zeilen, Spalten wie in Abschnitt 3 |
| Ack erst nach Commit | DB-Container pausieren, 10 Nachrichten senden, Ingestor per SIGKILL beenden, DB fortsetzen, Ingestor neu starten | alle 10 in `raw_messages` (Kopien mit `mqtt_dup = true` erlaubt), keine verloren |
| DB-Ausfall im Betrieb | Nachrichten senden, DB 20 s pausieren, weiter senden, fortsetzen | alle gespeichert; `pipeline_db_outages_total` = 1 |
| Poison | Payload mit NUL-Bytes, ungültigem UTF-8, Topic mit ungültigem Geräte-Segment | gespeichert mit `decode_note` bzw. `device_id = NULL`; nachfolgende Nachrichten nicht blockiert |
| retained | `info` retained publizieren, Ingestor neu verbinden | zweite Zeile mit `mqtt_retained = true` |
| geordneter Stopp | Last laufen lassen, SIGTERM | Exit 0 innerhalb von 10 s; in `ingest_events` `disconnected` vor `stop`; `ingest_connections` liefert `end_kind = disconnected`; nichts verloren nach Neustart |
| Broker-Neustart bei unbestätigtem Batch | DB pausieren, Nachrichten senden, Broker neu starten, DB fortsetzen | keine Nachricht fehlt; keine wurde vor ihrem Commit bestätigt (Kopien mit `mqtt_dup = true` erlaubt) |
| zweite Instanz | zweiten Ingestor mit derselben Client-ID starten | die ältere beendet sich mit CRITICAL und Exit 1, die neuere läuft weiter; kein Hin und Her |
| `ingest_events` | Start, Broker-Neustart, Stopp | `start`, `connected`, `disconnected`, `connected`, `stop`; `ingest_connections` liefert zwei Intervalle |
| Rückstau | Ingestor aus, 18.000 Nachrichten (30 Clients × 10 Hz × 60 s, `picosim` oder `benchmarks/mqtt_ingest/simulate.py`), Ingestor an | alle gespeichert; Batches überwiegend 1000; Dauer im Rahmen von ADR 0006, M3 |
| Broker-Persistenz (nach Schritt 9) | Ingestor aus, Nachrichten senden, Broker neu starten, Ingestor an | nichts verloren (prüft `persist_sqlite`) |

Mit dem Simulator lassen sich zusätzlich ganze Szenarien prüfen (`happy_path`, `reboot_mid_run`, `soak_1h --pace instant`): Anzahl der Zeilen in `raw_messages` je Topic gegen das Manifest.

## 10. Umsetzung in Schritten

Jeder Schritt endet mit grünen Tests und `uv run tools/dev.py check`.

| Schritt | Inhalt | Prüfung |
|---|---|---|
| 1 | `common/topics.py` | `test_topics.py` |
| 2 | `common/decode.py` | `test_decode.py` |
| 3 | `common/raw_store.py`; Fixture `raw_db` | Integrationstest: `COPY` als Rolle `ingestor`, Spalten und `CHECK raw_messages_source_fields` |
| 4 | Konstanten in `config/pipeline.py`, `common/lifecycle.py` | Unit-Test für das Stopp-Event |
| 5 | `ingest_mqtt/received.py`, `batching.py`, `rows.py` | `test_batching.py`, `test_ingest_rows.py` |
| 6 | `ingest_mqtt/writer.py` mit Fehlerbehandlung und Ersatzzeile (F3) | `test_ingest_writer.py`; Integrationstest DB-Ausfall |
| 7 | `receiver.py`, `events.py` (Ereignisse über die Queue, F1), `service.py`, `__main__.py`, Stopp-Ablauf | Integrationstests aus 9.2 (ohne Rückstau und Persistenz) |
| 8 | `metrics.py` (inkl. F5), Logging-Ereignisse, `enable_logger()`; Alarmregeln aus Abschnitt 7 in `infra/grafana/provisioning/alerting/pipeline.yaml` | Metriken im Endpunkt, Dashboard „Pipeline-Gesundheit“ zeigt den Abschnitt MQTT-Ingest, Alarme lösen bei gestopptem Ingestor aus |
| 9 | `infra/mosquitto/mosquitto.conf`, `start.sh`, `compose.yaml`, `.env.example` nach F6 (8.3) | Integrationstests Rückstau und Broker-Persistenz |
| 10 | Doku: architecture.md §4.1/§4.4 auf den umgesetzten Stand, README (Ingestor starten), ADR 0006 auf den umgesetzten Stand | Review |
| 11 | Nachmessung: `benchmarks/mqtt_ingest/run_e2e.py` mit dem echten Dienst statt des Prototyps; Ergebnisse in ADR 0006, M3 | Abnahmewerte aus Abschnitt 1 |
| 12 | ACLs für den Broker (`password_file`, `acl_file`; Benutzer je Pico, nur der Laptop auf `cmd` und `thesis/laptop/#`, nur der Ingestor liest `thesis/#`). Nicht Teil des Ingestors, aber **Voraussetzung für die erste echte Messreihe**: Mit `allow_anonymous true` und 512 MiB Warteschlange kann jedes Gerät im Netz `raw_messages` und den RAM des Brokers füllen | Verbindung ohne Zugangsdaten wird abgewiesen; Pico darf nur unter seiner `device_id` publizieren |

## 11. Stand der Umsetzung

Umgesetzt am 2026-10-05, Schritte 1–11. Prüfung: `uv run tools/dev.py check` (Lint, Format, Typen, alle Tests einschließlich Integration) grün.

| Teil | Dateien |
|---|---|
| geteilt | `src/pipeline/common/topics.py`, `decode.py`, `raw_store.py`, `lifecycle.py`; Konstanten in `config/pipeline.py` |
| Ingestor | `src/pipeline/ingest_mqtt/`: `items.py` (`Received`, `IngestEvent`), `batching.py`, `rows.py` (`prepare`), `receiver.py`, `writer.py`, `events.py`, `metrics.py`, `service.py`, `__main__.py` |
| Broker | `infra/mosquitto/mosquitto.conf`, `infra/mosquitto/start.sh`, `compose.yaml` (Dienst `mosquitto`), `.env.example` (`MQTT_PERSISTENCE`) |
| Grafana | drei Panels (Queue, älteste unbestätigte Nachricht, Batchgröße) in `pipeline-gesundheit.json`, drei Alarmregeln in `provisioning/alerting/pipeline.yaml` (in einem Grafana-Container geladen geprüft) |
| Tests | Unit: `test_topics`, `test_decode`, `test_batching`, `test_ingest_rows`, `test_ingest_receiver`, `test_ingest_writer`, `test_lifecycle`; Integration: `test_raw_store`, `test_ingest_mqtt` (8 Fälle aus 9.2), Fixtures in `tests/integration/conftest.py` und `containers.py` |
| Messung | `benchmarks/mqtt_ingest/run_e2e.py --modes service`, Ergebnisse in ADR 0006, M5 |

**Abweichungen vom Plan:**

| Plan | umgesetzt | Grund |
|---|---|---|
| Übernahme erkannt an Reason Code 142 | DISCONNECT vom Server mit Code 142 **oder 0** | Mosquitto 2.1.2 schickt bei einer Übernahme ein DISCONNECT ohne Reason Code (= 0); im Integrationstest wechselten sich zwei Instanzen sonst jede Sekunde ab. Ein Broker-Neustart kommt nicht als DISCONNECT vom Server an (gemessen) |
| `received.py` | `items.py` mit `Received` und `IngestEvent` | beide Arten liegen in derselben Queue (F1) |
| `INGEST_FATAL_RETRIES = 5` | `INGEST_FATAL_RETRY_PAUSES_S = (1, 2, 4, 8, 16)` | Anzahl und Pausen an einer Stelle |
| Grenzen von `pipeline_mqtt_store_duration_seconds` 1 ms … 10 s | dieselben Grenzen, feiner um 1 s (0,75; 1; 1,25; 1,5; 2; 3) | bei 1 s Batching liegen fast alle Werte dort; mit groben Grenzen war das p95 nicht aussagekräftig |
| – | `DB_CONNECT_OPTIONS` (Connect-Timeout, TCP-Keepalive, `tcp_user_timeout`) | eine pausierte oder weggebrochene DB soll den Writer nicht unbegrenzt blockieren |
| Container-Hilfen in `conftest.py` | `tests/integration/containers.py`; `benchmarks/` aus der Typprüfung genommen, Testordner als `ty`-Root | `ty` brach sonst an Warnungen (nicht auflösbare Importe) ab; `benchmarks/` laufen in eigener Umgebung |

**Annahmen aus 8.4:**

| Annahme | Ergebnis |
|---|---|
| SQLite-Plugin mit `global_plugin` übersteht einen Absturz | bestätigt: nach `docker kill` ist eine retained Nachricht mit `sqlite` noch da, mit `snapshot` verloren |
| paho verwirft beim Neuverbinden noch nicht gesendete PUBACKs | bestätigt im Quelltext von paho 2.1 (`reconnect()` leert die Ausgangswarteschlange) und im Test „Broker-Neustart bei unbestätigtem Batch“ |
| RAM des Brokers bei voller Warteschlange | offen; im Rückstau-Test (18.000 Nachrichten) unauffällig, volle 512 MiB nicht gemessen |
| `client.ack()` aus dem Writer-Thread | ohne Auffälligkeiten in allen Tests; Sperre aus 4.3 umgesetzt |

**Schritt 12 (ACLs)** umgesetzt nach [ADR 0007](adr/0007-mqtt-zugriff.md): `infra/mosquitto/acl`, Schalter `MQTT_AUTH` in `start.sh`, `src/pipeline/common/mqtt_auth.py` und `config/mqtt.py`, Befehl `uv run tools/dev.py mqtt-users`, Anmeldung des Ingestors, Tests `tests/integration/test_mqtt_acl.py`, `tests/unit/test_mqtt_auth.py`. Vorerst ohne Verschlüsselung.

