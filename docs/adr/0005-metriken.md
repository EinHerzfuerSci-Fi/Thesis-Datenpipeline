# ADR 0005: Metriken der Pipeline-Dienste

Stand: 2026-10-02
Status: angenommen, mit offenen Punkten (siehe Ende)

Legt fest, welche Prometheus-Metriken die Pipeline-Dienste liefern, wie sie heißen, wie lange Prometheus sie aufbewahrt und welche Dashboards und Alarme in Grafana darauf aufbauen. Grundlage: [`architecture.md`](../architecture.md) §7 (Pipeline-Telemetrie als Prometheus-Metriken), [ADR 0003](0003-ingest-elt.md) (Verzug von `processor` wird überwacht) und [ADR 0004](0004-logging.md) (Zähler der Log-Meldungen). Daten der Picos, auch deren Telemetrie, liegen in der Rohdaten-DB und sind nicht Teil dieser Metriken.

## Überblick

| Bereich | Entscheidung |
|---|---|
| Namen | Präfix `pipeline_` + Bereich (`mqtt`, `sd`, `processing`, `evaluation`, `db`, `log`); Basiseinheiten im Namen, `_total` für Zähler |
| Labels | nur mit begrenzten Werten: `kind`, `source`, `result`, `error_stage`, `level`, `status`, `database`; kein `device_id`, kein `error_code` |
| Dauern | `Histogram` mit eigenen Grenzen je Metrik |
| Verzug | Gauges aus `processor` **und** Alarm per SQL auf `processing_backlog`; beide alarmieren, Schwellen getrennt nach `source` |
| Aufbewahrung | 90 Tage |
| Kurzlebige Läufe | keine Metriken (`migrate`, SD-Importer per CLI; **angepasst durch ADR 0012:** `tools/dev.py sd-import`) |
| Grafana | Dashboard „Pipeline-Gesundheit“ und Alarmregeln per Provisioning |

---

## A. Grundsätze

### A1. Namen

| Variante | Tradeoff |
|---|---|
| **Gemeinsames Präfix + Bereich** ✅ | In Prometheus und Grafana sofort als eigene Metriken erkennbar, getrennt von denen der Bibliotheken (`process_*`, `python_*`); entspricht den Prometheus-Konventionen. Lange Namen. |
| Präfix je Dienst | Herkunft am Namen sichtbar; das zeigt aber schon das Label `instance`. Gemeinsame Metriken hätten in jedem Dienst einen anderen Namen. |
| ohne Präfix | Kurz. Kollisionen mit Bibliotheken möglich, schwer zu finden. |

Folge: Der Zähler aus ADR 0004 heißt `pipeline_log_messages_total`. Die Bereiche sind kurz gehalten (`mqtt`, `sd`, `processing`, `evaluation`) statt der Paketnamen.

### A2. Labels

Jeder Label-Wert ist eine eigene Zeitreihe. Ausgeschlossen sind Labels, deren Werte von außen kommen oder sehr viele sein können.

| Variante | Tradeoff |
|---|---|
| **Nur begrenzte Labels** ✅ | Sicher, wenige Hundert Zeitreihen. Fragen pro Pico oder pro Fehlercode beantwortet die DB (`raw_messages`, `raw_processing`). |
| zusätzlich `device_id` | Durchsatz pro Pico in Prometheus. Der Wert kommt aus dem Topic: Ein falsch konfigurierter Pico erzeugt neue Zeitreihen, die nie verschwinden; doppelt zur DB. |
| zusätzlich `error_code` | Fehlerverteilung als Zeitreihe. Viele selten genutzte Zeitreihen; doppelt zu `raw_processing`. |

`kind` im `ingestor` kommt aus dem Topic; was nicht in `datenspec.topics` steht, wird `unknown`.

### A3. Dauern

| Variante | Tradeoff |
|---|---|
| **`Histogram` mit eigenen Grenzen** ✅ | Perzentile in PromQL, auch über Instanzen; Grenzen passend zur Größenordnung. Grenzen müssen festgelegt werden. |
| `Histogram` mit Standardgrenzen (5 ms … 10 s) | Kein Festlegen. SD-Importe und Auswertungen über 10 s landen alle in der letzten Klasse. |
| `Summary` | Ohne Grenzen. Nicht über Instanzen zusammenfassbar; der Python-Client liefert keine Quantile. |

| Grenzen | Metriken |
|---|---|
| 1 ms … 1 s | Dauer pro Nachricht (`processor`) |
| 1 ms … 10 s | Empfang bis Commit im `ingestor` (**angepasst durch ADR 0006**: mit 1 s Batching liegt fast jede Nachricht über 0,1 s, ein DB-Ausfall über 1 s); Grenzen fein um die Batch-Frist (0,75 … 3 s) |
| 0,1 s … 1 h | Lag Empfang → verarbeitet |
| 1 s … 30 min | Dauer pro SD-Datei, pro Auswertung |

### A4. Verzug

Der Verzug steckt in der DB (View `processing_backlog`); sein wichtigster Fehlerfall ist, dass `processor` steht.

| Variante | Tradeoff |
|---|---|
| nur Gauges aus `processor` | Ein Alarmweg. Steht oder hängt `processor`, verschwindet bzw. veraltet die Metrik. |
| nur Alarm per SQL in Grafana | Funktioniert gerade, wenn `processor` steht. Kein Verlauf in Prometheus. |
| **beides** ✅ | Zeitreihe in Prometheus und ein Alarm, der nicht von `processor` abhängt. Zwei Stellen messen dasselbe; bei einem Problem kommen zwei Meldungen. |
| eigener Exporter (`sql_exporter`) | Unabhängig von `processor`, alles in Prometheus. Ein Container mehr. |

**Beide alarmieren**, mit denselben Schwellen, **getrennt nach `source`**: Nach einem SD-Import liegen auf einen Schlag ~86.000 Nachrichten an, das Alter der ältesten wächst dann regulär. Eine gemeinsame Schwelle müsste groß genug für SD sein und würde Hänger im Live-Betrieb spät melden.

| `source` | Schwelle (Alter der ältesten unverarbeiteten Nachricht) |
|---|---|
| `mqtt` | 2 min (Startwert) |
| `sd` | 30 min (Startwert) |

Die Startwerte werden angepasst, sobald der Durchsatz von `processor` bekannt ist; sie stehen nur in den Alarmregeln.

`processor` fragt die View dafür periodisch ab. Die View ist ein Anti-Join über ganz `raw_messages`; Alarm (jede Minute) und Gauges (Intervall noch offen) lesen sie also regelmäßig vollständig. Bei der jetzigen Datenmenge unkritisch; bei Bedarf über die offenen Indizes aus ADR 0003 bzw. ein kürzeres Zeitfenster entschärfen.

### A5. Aufbewahrung und kurzlebige Läufe

| Teilfrage | Gewählt | Verworfen |
|---|---|---|
| Aufbewahrung | 90 Tage (`--storage.tsdb.retention.time=90d` in `compose.yaml`); bei wenigen Hundert Zeitreihen grob einige MB pro Tag | 15 Tage (Standard; für die Thesis zu kurz); nach Größe begrenzt (Zeitraum unbestimmt) |
| Kurzlebige Läufe | keine Metriken; Ergebnisse stehen im Log bzw. in `imports` | Pushgateway (Container, Werte bleiben stehen, bis man sie löscht) |

---

## B. Katalog

Prometheus setzt selbst `job` und `instance` (z. B. `processor:8000`). Die Standardmetriken des Clients (`process_*`, `python_*`) bleiben an.

### B1. Alle Dienste (`src/pipeline/common/metrics.py`)

| Metrik | Typ | Labels | Zweck |
|---|---|---|---|
| `pipeline_log_messages_total` | Counter | `level` | Alarm auf ERROR/CRITICAL (ADR 0004) |
| `pipeline_build_info` | Info | `version` | welcher Stand wo läuft |
| `pipeline_db_connected` | Gauge 0/1 | `database` (`raw`, `results`) | Zustand der DB-Verbindung |
| `pipeline_db_outages_total` | Counter | `database` | Anzahl der DB-Ausfälle |

`database` ist nötig, weil `evaluator` mit beiden Datenbanken verbunden ist. Beide DB-Metriken setzt `DbOutage` in `common/db.py` (ADR 0004, D3); `recovered()` wird nach jeder gelungenen Verbindung aufgerufen. `start_metrics_server(port)` startet den Endpunkt auf `METRICS_PORT` und setzt `pipeline_build_info`.

### B2. `ingestor` (MQTT)

| Metrik | Typ | Labels | Zweck |
|---|---|---|---|
| `pipeline_mqtt_messages_received_total` | Counter | `kind` | Durchsatz |
| `pipeline_mqtt_messages_stored_total` | Counter | – | in `raw_messages` geschrieben |
| `pipeline_mqtt_store_failures_total` | Counter | – | Schreiben gescheitert (wird wiederholt) |
| `pipeline_mqtt_decode_notes_total` | Counter | – | Nachrichten mit `decode_note` |
| `pipeline_mqtt_store_duration_seconds` | Histogram | – | Empfang bis Commit |
| `pipeline_mqtt_connected` | Gauge 0/1 | – | Verbindung zum Broker |
| `pipeline_mqtt_reconnects_total` | Counter | – | Neuverbindungen |
| `pipeline_mqtt_sessions_lost_total` | Counter | – | Neuverbindung mit `session_present = false` |

**(angepasst durch ADR 0006)** Mit Queue und Writer-Thread zusätzlich:

| Metrik | Typ | Labels | Zweck |
|---|---|---|---|
| `pipeline_mqtt_queue_messages` | Gauge | – | Füllstand der Queue |
| `pipeline_mqtt_batch_messages` | Histogram (1 … 1000) | – | Nachrichten pro Batch; zeigt, ob bei Rückstau volle Batches entstehen |
| `pipeline_mqtt_unacked_oldest_seconds` | Gauge | – | Alter der ältesten empfangenen, noch nicht bestätigten Nachricht; wächst, wenn der Writer hängt oder die DB weg ist |

### B3. `sd-importer`

| Metrik | Typ | Labels | Zweck |
|---|---|---|---|
| `pipeline_sd_imports_total` | Counter | `status` (`landed`, `failed`; **angepasst durch ADR 0012:** `known`) | angelandete bzw. abgewiesene Dateien; `known` = Hash schon in `imports` |
| `pipeline_sd_lines_total` | Counter | – | angelandete Zeilen |
| `pipeline_sd_decode_notes_total` | Counter | – | Zeilen mit `decode_note` |
| `pipeline_sd_lines_skipped_total` (**ADR 0012**) | Counter | – | übersprungene leere Zeilen |
| `pipeline_sd_fallback_lines_total` (**ADR 0012**) | Counter | – | Ersatzzeilen (Base64), weil die DB eine Zeile abgelehnt hat |
| `pipeline_sd_import_duration_seconds` | Histogram | – | pro Datei |
| `pipeline_sd_inbox_files` | Gauge | – | wartende Dateien in der Inbox (**angepasst durch ADR 0012:** nur `*.jsonl`, ohne `known/`) |

### B4. `processor`

| Metrik | Typ | Labels | Zweck |
|---|---|---|---|
| `pipeline_processing_messages_total` | Counter | `kind`, `source`, `result`, `error_stage` (leer ohne Fehler) | Durchsatz und Fehler |
| `pipeline_processing_batch_duration_seconds` (**angepasst durch ADR 0009**, ersetzt `pipeline_processing_duration_seconds{kind}`) | Histogram | – | Verarbeiten und Schreiben eines Batches, inkl. Halbieren |
| `pipeline_processing_batch_messages` (**ADR 0009**) | Histogram | – | Nachrichten pro Batch |
| `pipeline_processing_lag_seconds` | Histogram | `source` | `processed_at − ts_received` |
| `pipeline_processing_backlog_messages` | Gauge | `source` | unverarbeitete Nachrichten (A4) |
| `pipeline_processing_backlog_oldest_seconds` | Gauge | `source` | Alter der ältesten unverarbeiteten Nachricht (A4) |
| `pipeline_processing_halted` | Gauge 0/1 | – | angehalten nach einem Trigger-Fehler; läuft der Prozess dabei weiter, steht `up` auf 1, und nur dieser Gauge zeigt den Zustand |
| `pipeline_sd_imports_completed_total` | Counter | `status` (`complete`, `incomplete`) | Abschluss von SD-Importen |
| `pipeline_processing_rebuild_active` (**ADR 0009**) | Gauge 0/1 | – | Durchlauf nach einem Neuaufbau läuft; Verzugs- und Fehler-Alarme schweigen |

### B5. `evaluator`

| Metrik | Typ | Labels | Zweck |
|---|---|---|---|
| `pipeline_evaluation_runs_total` | Counter | `result` (`ok`, `error`); **(angepasst durch ADR 0013)** zusätzlich `analysis` | Auswertungen |
| `pipeline_evaluation_duration_seconds` | Histogram | – ; **(angepasst durch ADR 0013)** `analysis` | pro Auswertung (beim Abgleich: je Boot) |
| `pipeline_evaluation_pending` | Gauge | – ; **(angepasst durch ADR 0013)** `analysis` | beendete Messreihen ohne Auswertung für den aktuellen Datenstand; beim Abgleich: Boots mit abgeschlossenem SD-Import ohne Ergebnis für ihren Datenstand |
| `pipeline_evaluation_last_cycle_timestamp_seconds` (**ADR 0013**) | Gauge | – | Ende des letzten vollständigen Durchlaufs, vor dem ersten der Start; Alarm „Abgleich MQTT/SD läuft nicht“ ab 9 h |
| `pipeline_clock_corrections_copied_total` | Counter | – | nachkopierte Zeitkorrekturen |

---

## C. Grafana

### C1. Dashboard „Pipeline-Gesundheit“

[`infra/grafana/dashboards/pipeline-gesundheit.json`](../../infra/grafana/dashboards/pipeline-gesundheit.json), Ordner „Thesis“, UID `pipeline-gesundheit`. Abschnitte:

| Abschnitt | Inhalt |
|---|---|
| Übersicht | Dienste erreichbar (`up`), Log-Meldungen je Level, ERROR/CRITICAL im Zeitraum, DB-Verbindung und -Ausfälle, Versionen |
| Verarbeitung | Nachrichten je Ergebnis, Fehler je Stufe, Verzug (Gauges und direkt aus `processing_backlog`), Dauer und Lag (p95), angehalten, SD-Importe abgeschlossen |
| MQTT-Ingest | Empfangen je Art, gespeichert/gescheitert, Empfang bis Commit (p95), Broker-Verbindung, Neuverbindungen, verlorene Sessions, `decode_note`, Verbindungsintervalle aus `ingest_connections` |
| SD-Import | Importe je Status, Zeilen, Dauer (p95), Inbox |
| Auswertung | Auswertungen je Ergebnis, Dauer (p95), ausstehend, Zeitkorrekturen |

Panels zu Diensten, die es noch nicht gibt, bleiben leer.

### C2. Alarmregeln

[`infra/grafana/provisioning/alerting/pipeline.yaml`](../../infra/grafana/provisioning/alerting/pipeline.yaml), Gruppe `pipeline`, Auswertung jede Minute.

| Regel | Quelle | Bedingung | `for` |
|---|---|---|---|
| Verzug MQTT (DB) | SQL auf `processing_backlog` | älteste MQTT-Nachricht > 120 s | 1 min |
| Verzug SD (DB) | SQL auf `processing_backlog` | älteste SD-Zeile > 1800 s | 1 min |
| Verzug MQTT (Prometheus) | `pipeline_processing_backlog_oldest_seconds{source="mqtt"}` | > 120 s | 1 min |
| Verzug SD (Prometheus) | `pipeline_processing_backlog_oldest_seconds{source="sd"}` | > 1800 s | 1 min |
| Fehler in einem Pipeline-Dienst | `increase(pipeline_log_messages_total{level=~"ERROR\|CRITICAL"}[5m])` je `instance` | > 0 | sofort |
| Verarbeitung angehalten | `pipeline_processing_halted` | > 0 | sofort |
| Fehler in der Verarbeitung (MQTT) (**ADR 0009**) | `increase(pipeline_processing_messages_total{result=~"error\|conflict", source="mqtt"}[5m])` | > 0 | sofort |
| Neuaufbau ohne Fortschritt (**ADR 0009**) | `pipeline_processing_rebuild_active == 1` und kein Zuwachs von `pipeline_processing_messages_total` in 5 min | > 0 | 5 min |

**(angepasst durch ADR 0009)** Während eines Neuaufbaus (`pipeline_processing_rebuild_active` = 1) schweigen die vier Verzugs-Regeln und „Fehler in der Verarbeitung“: die Prometheus-Regeln über `unless on() (max(pipeline_processing_rebuild_active) == 1)`, die SQL-Regeln über eine zweite Abfrage `max(pipeline_processing_rebuild_active) or vector(0)` und den Ausdruck `$A * (1 - $B)`. Fehlt der Gauge (processor steht), zählt er als 0, und die Alarme greifen. Ein `$A` in Ausdrücken übernimmt Grafana 13 beim Provisioning unverändert (geprüft).
| Ingestor nicht erreichbar (**ADR 0006**) | `up{job="pipeline", instance="ingestor:8000"}` | == 0 | 2 min |
| Ingestor ohne Broker (**ADR 0006**) | `pipeline_mqtt_connected` | == 0 | 2 min |
| Ingestor bestätigt nicht (**ADR 0006**) | `pipeline_mqtt_unacked_oldest_seconds` | > 60 s | 1 min |

**(angepasst durch ADR 0006)** Die drei Regeln für den Ingestor schließen eine Lücke: Der Verzugs-Alarm sieht nur Nachrichten, die schon in `raw_messages` stehen; steht oder hängt der Ingestor, bleibt `processing_backlog` leer. Umgesetzt am 2026-10-05 in `infra/grafana/provisioning/alerting/pipeline.yaml`. Läuft nur die Infrastruktur ohne Profil `pipeline` (Entwicklung), löst „Ingestor nicht erreichbar“ dauernd aus.

- Fehlen Daten (Metrik noch nicht vorhanden), ist der Zustand `OK` (`noDataState`); scheitert eine Abfrage (z. B. DB weg), `Error`.
- Ohne Kontaktpunkt erscheinen die Alarme nur in Grafana.
- In Provisioning-Dateien ersetzt Grafana `$…` durch Umgebungsvariablen; Vorlagen in den Annotationen verwenden deshalb `{{ index .Labels "instance" }}` statt `$labels`.

---

## Offene Punkte

- **Startwerte der Verzugs-Schwellen** (2 min / 30 min) prüfen, sobald `processor` läuft.
- ~~**Intervall**, in dem `processor` die View für die Gauges abfragt~~: Die Gauges kommen aus der eigenen Abholung, nach jeder Runde (ADR 0009, F).
- **Alarm auf `up == 0`** (Dienst nicht erreichbar) für die übrigen Dienste ist nicht festgelegt; er würde heute dauernd auslösen, weil die Dienste noch fehlen. Für den Ingestor festgelegt in C2 (ADR 0006).
- **Kontaktpunkt** für Benachrichtigungen (E-Mail o. ä.).
- **Umsetzung in den Diensten:** Metriken aus B2–B5, Aufruf von `start_metrics_server(METRICS_PORT)`, `DbOutage` in den Verbindungsschleifen.
- **Namen** der Metriken sind Vorschläge.
