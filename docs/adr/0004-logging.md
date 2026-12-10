# ADR 0004: Logging der Pipeline-Dienste

Stand: 2026-10-02
Status: angenommen, mit offenen Punkten (siehe Ende)

Legt fest, wie die Pipeline-Dienste (`ingestor`, `sd-importer`, `processor`, `evaluator`, `migrate`) loggen, wo die Logs landen und welche Ereignisse des Ingests zusätzlich in der Rohdaten-DB stehen. Baut auf [ADR 0003](0003-ingest-elt.md) auf. Punkte in ADR 0001–0003 und in [`architecture.md`](../architecture.md), die sich dadurch ändern, sind dort mit **(angepasst durch ADR 0004)** markiert.

Nicht gemeint ist die Tabelle `logs`: Sie enthält die Log-Meldungen der Picos (`k = log`).

## Überblick

| Bereich | Entscheidung |
|---|---|
| Kanäle | Ergebnis pro Nachricht in `raw_processing`, Zahlen in Prometheus, Ereignisse des Dienstes im Log |
| Fehler einzelner Nachrichten | nur `raw_processing` und Metriken, keine Log-Zeile |
| Unerwartete Ausnahme | `result = error`, `error_code` = voll qualifizierte Ausnahmeklasse, dazu ERROR mit Stacktrace |
| Tracing | keins; Kennungen (`raw_id`, `import_id`, …) stehen in den Log-Zeilen |
| Ziel | stdout → Docker; in Grafana nur der Zähler `pipeline_log_messages_total{level}` |
| Format | JSON pro Zeile, Standardbibliothek mit eigenem Formatter, Kontext per `contextvars` |
| Felder | `ts`, `level`, `service`, `logger`, `msg`, `exc`, `exc_type`, alles Mitgegebene unter `ctx` |
| Levels | CRITICAL = Dienst hält an; DB weg: WARNING, nach 3 min ERROR, Erholung INFO |
| Bibliotheken | eigenes Level `LOG_LEVEL_LIBS`; paho-mqtt angebunden |
| Konfiguration | Unterpaket `src/pipeline/common/config/`: Konstanten in `pipeline.py`; Netzwerk (`network.py`) und DB-Zugangsdaten (`db.py`) getrennt per Umgebungsvariablen; Verbindungsaufbau in `common/db.py` |
| Rotation | Docker-Treiber `local` für alle Dienste: DB 20 MB × 5, übrige 10 MB × 3 |
| Ingest in der DB | `imports.error` für `failed`; neue Tabelle `ingest_events` mit Verbindungs- und Prozessereignissen des `ingestor`, Intervalle per View |
| Aufbewahrung | Logs flüchtig; was die Thesis dauerhaft braucht, steht in der DB |

---

## A. Kanäle und was ins Log gehört

| Kanal | Inhalt | dauerhaft |
|---|---|---|
| `raw_processing` | Ergebnis jeder einzelnen Nachricht ([ADR 0003, B/C](0003-ingest-elt.md#b-verarbeitungsstand-raw_processing)) | bis zum Neuaufbau |
| `imports`, `ingest_events` | Ergebnis jeder SD-Datei, Verbindungen und Prozessläufe des `ingestor` (G) | ja |
| Prometheus | Durchsatz, Ergebnisse je `result`/`error_stage`, Verzug, Dauer, Neuverbindungen, Anzahl der Log-Meldungen je Level | Aufbewahrung von Prometheus |
| Log | Ereignisse des Dienstes: Start/Stopp, Konfiguration, Verbindungsprobleme, abgeschlossene Importe, Stacktraces | nein (F, H) |

### A1. Fehler einzelner Nachrichten: nur `raw_processing`

Eine Nachricht mit `result = error` erzeugt **keine** Log-Zeile.

| Variante | Tradeoff |
|---|---|
| **Nur `raw_processing`** ✅ | Eine Quelle; das Log bleibt klein und zeigt den Zustand des Dienstes. Keine Flut bei gehäuften Fehlern (SD-Datei mit ~86.000 Zeilen, Neuaufbau). Datenfehler sieht man in Grafana bzw. per SQL, nicht in `docker logs`. |
| jede Nachricht als WARNING | Live sichtbar. Doppelt zu `raw_processing`; tausende Zeilen genau dann, wenn Fehler auftreten; verdrängt mit der Rotation die Dienstereignisse; ein Neuaufbau loggt alle alten Fehler erneut. |
| zusammengefasst pro Zeitraum | Menge begrenzt. Doppelt zu den Prometheus-Zählern, eigener Aggregationscode. |
| zusammengefasst pro SD-Import bzw. Neuaufbau | Natürliche Einheit. Für Live-MQTT keine Einheit vorhanden. |
| einzeln, gedrosselt je `error_code` | Konkrete Beispiele. Mehr Code; das Log ist unbemerkt unvollständig. |

`conflict`, `ignored` und `decode_note` bekommen ebenfalls keine eigene Log-Regel; sie stehen in `raw_processing` bzw. `raw_messages` und in den Zählern.

### A2. Unerwartete Ausnahmen im eigenen Code

ADR 0003 regelt deterministische Fehler (`result = error`), vorübergehende Fehler (keine Zeile, neuer Versuch) und Trigger-Fehler (anhalten). Eine unerwartete Ausnahme im eigenen Code (z. B. `KeyError` im Mapping) ist deterministisch, aber ein Bug. Sie wird behandelt wie ein deterministischer Fehler:

- Zeile in `raw_processing` mit `result = error`, `error_stage` = Stufe, in der sie auftrat, `error_code` = **voll qualifizierte Ausnahmeklasse** (`builtins.KeyError`, `psycopg.errors.CheckViolation`), `error` = Meldung;
- dazu `log.exception(…)`: ERROR mit Stacktrace (`exc`, `exc_type` in derselben Schreibweise wie `error_code`) und `raw_id` aus dem Kontext.

| Variante | Tradeoff |
|---|---|
| **`result = error` + ERROR mit Stacktrace, jedes Mal** ✅ | Die Verarbeitung läuft weiter, der Stacktrace bleibt erhalten; nach dem Fix bringt ein Neuaufbau die Daten in Ordnung. Trifft ein Bug jede Nachricht, entsteht eine Flut von Stacktraces (bewusst in Kauf genommen: der Bug fällt sofort auf). |
| wie oben, Stacktrace nur einmal je Ausnahmeklasse und Codestelle | Keine Flut. Mehr Code. |
| anhalten wie beim Trigger-Fehler | Kein `error` für Bugs. Eine einzige Nachricht blockiert die ganze Verarbeitung; widerspricht „Fehlerhafte Nachrichten halten die Verarbeitung nicht an“. |

---

## B. Ziel und Sichtbarkeit

### B1. Kein Tracing

| Variante | Tradeoff |
|---|---|
| **Kennungen in den Log-Zeilen** ✅ | `raw_id`, `import_id`, `device_id`, `boot_id`, `run_id`, `ingest_run_id` stehen in jeder betroffenen Zeile; Dauern kommen aus Prometheus. Keine neuen Abhängigkeiten. Keine Zeitleiste pro Nachricht. |
| OpenTelemetry + Tempo | Zeitleiste pro Nachricht, Sprünge zwischen Logs, Traces und Metriken. Neue Abhängigkeiten und ein Container; der Kontext muss über die DB (`raw_messages`) von Hand weitergegeben werden, weil `ingestor` und `processor` nicht direkt miteinander sprechen. |

Für eine Nachricht über alle Dienste hinweg ist `raw_id` die Kennung: eindeutig und beim Neuaufbau unverändert.

### B2. stdout und ein Zähler in Prometheus

Die Dienste schreiben auf stdout, Docker speichert (F). Ein `logging.Handler` zählt jede Meldung je Level im Prometheus-Zähler `pipeline_log_messages_total{level}`; den Dienst unterscheidet Prometheus über das Scrape-Ziel. Grafana alarmiert auf ERROR und CRITICAL.

| Variante | Tradeoff |
|---|---|
| **stdout + Zähler in Prometheus** ✅ | Kein neuer Container, keine neue Abhängigkeit (`prometheus-client` ist vorhanden). Grafana zeigt, **dass** etwas passiert ist, nicht **was**; den Text liest man per `docker logs`. |
| Loki (per OTLP oder Alloy) | Die Meldungen selbst in Grafana, filterbar nach Kennungen. Ein bis zwei Container mehr; bei OTLP neue Abhängigkeiten. |
| eigene DB-Tabelle | Kein neuer Container. Fällt die DB aus, gehen die Logs verloren, die diesen Ausfall zeigen sollen; jede Log-Zeile ist ein Schreibvorgang. |
| Logs in Prometheus | Nicht möglich: Prometheus speichert Zahlen, keine Texte. |

**Nachrüsten:** Loki lässt sich ohne Codeänderung ergänzen. Alloy holt die Logs über die Docker-API (`loki.source.docker`); das direkte Lesen der Log-Dateien ist mit dem Treiber `local` nicht zulässig (F).

`migrate` wird von Prometheus nicht abgefragt; sein Zähler ist wirkungslos, ein Abbruch zeigt sich über den Exit-Code und die Dienste, die nicht starten.

---

## C. Format

### C1. JSON pro Zeile, Standardbibliothek + `contextvars`

| Variante | Tradeoff |
|---|---|
| **JSON** ✅ | Maschinell lesbar, ein späteres Loki liest es mit `\| json`; ein Stacktrace bleibt eine Zeile. In `docker logs` nur mit `jq` bzw. Werkzeugen der IDE bequem lesbar. |
| Text mit angehängten `key=value` | Am besten lesbar. Nur locker strukturiert; mehrzeilige Stacktraces zerfallen in einem späteren Sammler. |
| logfmt | Lesbar und zerlegbar. Eigener Formatter mit Escaping. |

Immer JSON, auch lokal; kein Umschalter.

| Umsetzung | Tradeoff |
|---|---|
| **Standardbibliothek + eigener Formatter + `contextvars`** ✅ | Keine Abhängigkeit. Kennungen werden einmal pro Nachricht, Import oder Lauf gesetzt und von einem `logging.Filter` an jede Zeile gehängt, auch an Meldungen aus tieferen Funktionen. Werte eines Aufrufs per `extra=`. |
| Standardbibliothek ohne `contextvars` | Kennungen bei jedem Aufruf per `extra=`. |
| `structlog` | `bind()`, fertige Renderer. Neue Abhängigkeit, zweite Logging-API; Anbindung der Bibliotheks-Logs aufwendig. |

### C2. Felder

| Feld | Inhalt |
|---|---|
| `ts` | ISO 8601 in UTC mit Millisekunden, aus `record.created` (Zeitpunkt der Meldung) |
| `level` | `DEBUG` … `CRITICAL` wie in der Standardbibliothek |
| `service` | Paketname (`ingest_mqtt`, `sd_import`, `processing`, `evaluation`, `migrate`), abgeleitet aus dem Modulnamen von `__main__`; fehlt, wenn er nicht ableitbar ist (pytest, Notebook) |
| `logger` | `record.name`, unterscheidet eigene Meldungen (`pipeline.*`) von Bibliotheken |
| `msg` | fester Text, der das Ereignis benennt (C3) |
| `exc` | Stacktrace als ein String (`formatException`, inkl. Ketten), nur bei einer Ausnahme |
| `exc_type` | voll qualifizierte Klasse der äußersten Ausnahme, inkl. `builtins.` |
| `ctx` | alles, was der Code mitgibt: Kennungen aus `contextvars` und Werte per `extra=` |

Feldnamen in `ctx` folgen den DB-Spalten (`raw_id`, `import_id`, `device_id`, `boot_id`, `run_id`, `ingest_run_id`). Die Version steht nur in der Startmeldung: `pipeline_version()` liefert Paketversion + Git-Stand, z. B. `0.1.0+a1e1dc3` (`-dirty` bei nicht committeten Änderungen). Im Image kommt der Git-Stand aus dem Build-Argument `GIT_COMMIT` (`compose.yaml` reicht `${GIT_COMMIT:-unknown}` durch; vor dem Build `GIT_COMMIT=$(git describe --always --dirty)` setzen; `uv run tools/dev.py build` erledigt das), lokal aus `git describe`; sonst `unknown`.

Beispiel:

```json
{"ts":"2026-09-30T12:00:00.123Z","level":"ERROR","service":"processing","logger":"pipeline.processing.mapping","msg":"Unerwartete Ausnahme bei der Verarbeitung","ctx":{"raw_id":123,"device_id":"e6614103e7a1b2c3"},"exc_type":"builtins.KeyError","exc":"Traceback (most recent call last):\n  …\nKeyError: 'tcs'"}
```

| Teilfrage | Gewählt | Verworfen |
|---|---|---|
| Name in `service` | Paketname, aus dem Modulnamen abgeleitet | compose-Name per Umgebungsvariable (Pflege in jedem Dienst); als Parameter im Code |
| Werte | fester Text in `msg`, Werte als Felder: `msg` ist filter- und zählbar | Werte im Text (nicht gruppierbar); Mischform |
| Stacktrace | String + `exc_type` | nur String (Typ nicht filterbar); flach in Teilen (passt nicht zu Ketten); vollständig verschachtelt (viel Code, sehr lange Zeilen); gekürzt; Fingerabdruck |
| Schreibweise des Typs | voll qualifiziert, gleich wie `error_code` (A2) | nur Klassenname (nicht eindeutig, z. B. `ValidationError`) |
| Mitgegebene Felder | alle unter `ctx`: keine Kollision mit den festen Feldern möglich | oben (Kollisionsregel nötig); Kennungen oben, Werte in `ctx` |
| Version | nur in der Startmeldung | in jeder Zeile |

Unabhängig davon verbietet die Standardbibliothek `extra`-Schlüssel, die `LogRecord`-Attribute überschreiben (`name`, `msg`, `args`, `module`, …); sie lösen beim Aufruf einen `KeyError` aus.

### C3. Konvention für Log-Aufrufe

```python
log.info("SD-Import abgeschlossen", extra={"status": "complete"})
```

`msg` enthält keine variablen Teile (keine f-Strings, kein `%`), Werte stehen in `extra`. ruff prüft das mit den Regeln `G` (in `pyproject.toml` aktiv), u. a. G002/G004 (`%`, f-String im Log-Aufruf) und G101 (`extra`-Schlüssel, der ein `LogRecord`-Attribut überschreibt).

---

## D. Level-Konzept

### D1. Bedeutung

| Level | Bedeutung |
|---|---|
| `DEBUG` | Details für die Entwicklung; im Betrieb aus |
| `INFO` | normaler Ablauf eines Dienstes |
| `WARNING` | ungewöhnlich, der Dienst hilft sich selbst |
| `ERROR` | eine Arbeitseinheit ist gescheitert, der Dienst läuft weiter; ein Mensch sollte hinschauen (Alarm) |
| `CRITICAL` | der Dienst hält an oder beendet sich (Alarm) |

### D2. Ereignisse

| Dienst | Ereignis | Level | `ctx` |
|---|---|---|---|
| alle | Start mit Version und Konfiguration (ohne Geheimnisse) | INFO | `version` |
| alle | geordneter Stopp (SIGTERM) | INFO | |
| alle | ungültige Konfiguration beim Start, Dienst beendet sich | CRITICAL | |
| alle | unbehandelte Ausnahme (Hooks, siehe E1) | CRITICAL | |
| alle | DB-Verbindung verloren / nach 3 min weiter weg / wieder da | siehe D3 | |
| `ingestor` | mit dem Broker verbunden | INFO | `session_present` |
| `ingestor` | Neuverbindung mit `session_present = false` (Broker hat die Session verloren, möglicher Datenverlust) | WARNING | |
| `ingestor` | Verbindung unerwartet getrennt | WARNING | `reason` |
| `ingestor` | Verbindungsversuch gescheitert | WARNING, jeder Versuch | `reason` |
| `ingestor` | Trennung beim eigenen Stopp (**ADR 0006**) | INFO | |
| `ingestor` | Start mit `MQTT_AUTH=off`: Broker ohne Anmeldung (**ADR 0007**) | WARNING | |
| `ingestor` | Session von anderer Instanz übernommen (DISCONNECT vom Server mit Code 142 oder, wie bei Mosquitto 2.1.2, ohne Code), Dienst beendet sich (**ADR 0006**) | CRITICAL | `reason` |
| `ingestor` | Ereignis für `ingest_events` nicht schreibbar, verworfen (**ADR 0006**) | ERROR | `event` |
| `ingestor` | Schema-, Rechte- oder Programmfehler beim Schreiben; nach 5 Versuchen Ende (**ADR 0006**) | ERROR, zuletzt CRITICAL | |
| `sd-importer` | Datei erkannt | INFO | `file_name` |
| `sd-importer` | Datei angelandet | INFO | `import_id`, `lines_total`, `lines_skipped`, `decode_notes`, `fallbacks` |
| `sd-importer` | Datei bekannt, nach `known/` verschoben (**ADR 0012**) | INFO | `file_name`, `import_id` der früheren Zeile |
| `sd-importer` | Datei leer → `failed` (**angepasst durch ADR 0012**, vorher „nicht lesbar“) | ERROR | `import_id`, `error` |
| `sd-importer` | Datei nicht lesbar, bleibt liegen (**ADR 0012**) | ERROR, einmal je Datei und Prozesslauf | `file_name`, `reason` |
| `sd-importer` | andere Datei in der Inbox, bleibt liegen (**ADR 0012**) | WARNING, einmal je Datei und Prozesslauf | `file_name` |
| `sd-importer` | Archivieren gescheitert | ERROR, einmal je Datei und Prozesslauf | `file_name`, `reason` |
| `sd-importer` | Ersatzzeile gespeichert bzw. abgelehnt (**ADR 0012**) | ERROR mit Stacktrace bzw. CRITICAL | `import_id`, `line_no` |
| `sd-importer` | Schema-, Rechte- oder Programmfehler; nach 5 Versuchen Ende (**ADR 0012**) | ERROR, zuletzt CRITICAL | `file_name`, `attempt` |
| `sd-importer` | Datei noch nicht fertig kopiert, später erneut | DEBUG | `file_name` |
| `processor` | SD-Import abgeschlossen | INFO | `import_id`, `status` |
| `processor` | unerwartete Ausnahme in einer Nachricht (A2) | ERROR | `raw_id` … |
| `processor` | Trigger-Fehler, Verarbeitung hält an ([ADR 0003, B5](0003-ingest-elt.md#b5-bezug-auf-raw_messages-trigger--prüf-views)) | CRITICAL | `raw_id` |
| `evaluator` | Auswertung begonnen / fertig | INFO | `device_id`, `run_id`, Dauer |
| `evaluator` | Auswertung gescheitert | ERROR | `device_id`, `run_id` |
| `evaluator` | Zeitkorrekturen nachkopiert | INFO | Anzahl |
| `evaluator` | Boot noch nicht vorhanden, später erneut | DEBUG | |
| `evaluator` | **(ADR 0013)** Durchlauf des Abgleichs begonnen / fertig | INFO | `analysis`, `pending`, `ok`, `unchanged`, `failed` |
| `evaluator` | **(ADR 0013)** Boot abgeglichen / schon abgeglichen | INFO | `device_id`, `boot_id`, `import_ids`, Zahlen, `card_basis`, Dauer |
| `evaluator` | **(ADR 0013)** Abgleich eines Boots gescheitert (steht auch als `error` in der Ergebnis-DB) | ERROR | `device_id`, `boot_id`, `import_ids` |
| `evaluator` | **(ADR 0013)** Durchlauf gescheitert (außerhalb der Boots) | ERROR | `analysis` |
| `migrate` | Migration angewendet / fertig | INFO | |
| `migrate` | Abbruch | CRITICAL | |

| Teilfrage | Gewählt | Verworfen |
|---|---|---|
| `session_present = false` | WARNING: Der Dienst kann nichts tun, die Auswertung erkennt den Fall über `ingest_events` | ERROR |
| SD-Datei nicht lesbar | ERROR: Ein Mensch muss die Datei prüfen, ein neuer Versuch ist wegen `file_hash UNIQUE` nicht automatisch möglich. **(angepasst durch ADR 0012)** Eine unlesbare Datei hat keinen Hash, bleibt liegen und wird im nächsten Scan erneut versucht; `failed` gibt es nur noch für „Datei leer“ | WARNING (Datenproblem wie A1) |
| Abbruch von `migrate` | CRITICAL, passend zu D1; erwartete und unerwartete Fehler bekommen dasselbe Level | ERROR (bisheriger Code) |

### D3. Wiederholungen

**DB-Verbindung** (alle Dienste):

| Moment | Log |
|---|---|
| erster Fehlschlag | WARNING |
| weitere Versuche | nichts (höchstens DEBUG) |
| Ausfall dauert 3 min | ERROR, einmal |
| Verbindung wieder da | immer INFO mit der Dauer des Ausfalls |

**Broker** (`ingestor`): jeder gescheiterte Versuch als WARNING, ohne Schwelle. paho vergrößert den Abstand zwischen den Versuchen; die Menge bleibt auch bei langen Ausfällen begrenzt.

| Variante | Tradeoff |
|---|---|
| **Erster Fehlschlag WARNING, Schwelle ERROR, Erholung INFO** ✅ (DB) | Wenige Zeilen pro Ausfall; lange Ausfälle lösen über den Zähler einen Alarm aus. Zustand im Code, eine Schwelle. |
| jeder Versuch als WARNING ✅ (Broker) | Kein Code; ohne Schwelle kein Alarm. |
| Schwelle löst CRITICAL aus | Widerspricht D1, weil der Dienst weiterläuft; verworfen. Ebenso verworfen: den Dienst nach der Schwelle beenden (Neustart-Schleife, solange die DB weg ist). |

### D4. Bibliotheken

| Variante | Tradeoff |
|---|---|
| **zwei Einstellungen: `LOG_LEVEL` (eigene Logger `pipeline.*`) und `LOG_LEVEL_LIBS` (übrige, Standard WARNING)** ✅ | Beim Fehlersuchen eigene Details ohne das Rauschen von watchdog oder psycopg. |
| ein `LOG_LEVEL` für alles | Einfachst. DEBUG schaltet auch alle Bibliotheken auf DEBUG. |
| Bibliotheken fest auf WARNING | Details einer Bibliothek nur per Codeänderung. |

paho-mqtt loggt nur nach `client.enable_logger()`; es wird angebunden, damit Gründe für Trennungen auf Protokollebene im selben Strom erscheinen.

---

## E. Einrichtung und Konfiguration

### E1. Gemeinsame Einrichtung in `src/pipeline/common/`

Eine Funktion, die jedes `__main__` als Erstes aufruft (auch `migrate`; dessen `logging.basicConfig` entfällt). Sie richtet ein:

- den JSON-Formatter auf **stdout** (`StreamHandler` schreibt sonst auf stderr),
- die Levels aus `LOG_LEVEL` und `LOG_LEVEL_LIBS`,
- das Einsammeln der Kennungen für `ctx`: der Formatter liest sie beim Schreiben jeder Zeile aus `contextvars` (`log_context()`, pro Nachricht, Import usw.) und aus einem prozessweiten Kontext (`bind_process_context()`, z. B. `ingest_run_id`; gilt auch in Threads, die den `contextvars`-Kontext nicht erben),
- die Ableitung von `service`,
- den Zähler `pipeline_log_messages_total{level}`,
- `sys.excepthook` und `threading.excepthook` (unbehandelte Ausnahmen, auch im Netzwerk-Thread von paho) sowie `logging.captureWarnings(True)`, damit auch diese Ausgaben JSON sind.

### E2. Konfiguration

Unterpaket `src/pipeline/common/config/`:

| Was | Wo | Mechanismus |
|---|---|---|
| Einstellungen der Pipeline, u. a. `LOG_LEVEL`, `LOG_LEVEL_LIBS`, Schwelle für den DB-Ausfall (3 min) | `config/pipeline.py` | Konstanten |
| Netzwerk: `MQTT_HOST`, `MQTT_PORT`, `RAW_DB_HOST`, `RAW_DB_PORT`, `RESULTS_DB_HOST`, `RESULTS_DB_PORT`, `METRICS_PORT` | `config/network.py`, eine Klasse `NetworkSettings` | Umgebungsvariablen aus `compose.yaml`; Standardwerte für den lokalen Start (`localhost`, Port-Freigaben aus `compose.yaml`) |
| DB-Zugangsdaten: Name, Benutzer, Passwort | `config/db.py`, je DB eine Klasse: `RawDbSettings` (`RAW_DB_*`), `ResultsDbSettings` (`RESULTS_DB_*`) | Umgebungsvariablen bzw. `.env`, Passwörter als `SecretStr` |
| Passwörter aller Rollen (nur `migrate`) | `pipeline.migrate`: `MigrateRawDbSettings`, `MigrateResultsDbSettings` (Unterklassen) | wie oben |

`config.load()` lädt eine Settings-Klasse; Fehlermeldungen nennen nur die Namen fehlender oder ungültiger Variablen, nie die Werte. Verbunden wird über `common/db.py`: `connect(network, db, …)` nimmt Host und Port aus `NetworkSettings`, Name und Rolle aus der DB-Klasse; `migrate` ersetzt die Rolle für Bootstrap und Migrationen. Die Namen der Umgebungsvariablen sind unverändert.

`user`/`password` bedeuten je Dienst die eigene Rolle (`RAW_DB_USER=processor` …), nur in `migrate` den Superuser des Containers (wie in `compose.yaml`).

| Teilfrage | Gewählt | Verworfen |
|---|---|---|
| Einstellungen der Pipeline | Konstanten im Code: nachvollziehbar im Git; jede Änderung braucht einen neuen Build des Images (`src/` wird ins Image installiert) | Settings-Modul mit Standardwerten, überschreibbar per Umgebung; Python-Datei als Volume |
| Netzwerk | Umgebungsvariablen: Hosts und Ports stehen dort, wo das Netzwerk definiert ist; lokal einfach auf `localhost` umzustellen | Python-Datei (lokaler Start bräuchte Codeänderung) |
| DB-Host und -Port | bei der Netzwerk-Konfiguration: alle Adressen an einer Stelle, Zugangsdaten klar abgegrenzt | zusammen mit den Zugangsdaten (wie bisher in `pipeline.migrate`) |
| Ablage | Unterpaket `common/config/` mit `pipeline.py`, `network.py`, `db.py` | je Bereich eine Datei `config_*.py`; eine Datei für alles aus der Umgebung; Basisklassen in `common/`, konkrete Settings in jedem Dienst |
| Schnitt Netzwerk | eine Klasse für alle Hosts und Ports, mit Standardwerten. Folge: Fehlt eine Variable in `compose.yaml`, scheitert der Dienst an `localhost` statt mit einem Konfigurationsfehler | eine Klasse pro Ziel (MQTT, Rohdaten-DB, Ergebnis-DB, Metriken) |
| Schnitt DB | je DB eine Klasse (Ausnahme vom Schnitt pro Bereich): Jede Klasse prüft vollständig, `migrate` und die Dienste laden nur, was sie brauchen | eine Klasse für beide DBs mit optionalen Feldern der Ergebnis-DB (Fehler erst beim Verbinden); alles Pflicht und `RESULTS_DB_*` auch an `migrate` |
| Passwörter der Rollen | bleiben in `pipeline.migrate`: Nur `migrate` sieht sie | in `common/` (jeder Dienst könnte alle laden) |
| Verbindungsaufbau | eine Funktion `connect()` in `common/db.py` | jeder Dienst baut selbst |

Die Dateien liegen im Paket, weil nur `src/pipeline/` ins Image gelangt. Konstanten, die Pfade im Container betreffen (Inbox, Archiv des SD-Importers), müssen zu den Volumes in `compose.yaml` passen.

---

## F. Rotation der Docker-Logs

Treiber `local` für **alle** Dienste in `compose.yaml`, über zwei Anker (z. B. `x-logging-db` für `db-raw` und `db-results`, `x-logging` für alle übrigen; die Pipeline-Dienste erhalten ihn über `x-pipeline`).

| Gruppe | `max-size` | `max-file` | höchstens |
|---|---|---|---|
| Datenbanken | 20 MB | 5 | 100 MB pro Container |
| übrige Dienste | 10 MB | 3 | 30 MB pro Container |

| Variante | Tradeoff |
|---|---|
| **`local`** ✅ | Komprimiert, eingebaute Grenzen (Standard 20 MB × 5). Die Dateien darf nur Docker lesen; ein späteres Loki muss die Docker-API nutzen. |
| `json-file` mit Grenzen | Docker-Standard, Dateien direkt lesbar. Unkomprimiert. |
| ohne Grenzen | Das Log wächst unbegrenzt. |

Docker teilt Zeilen über 16 KB in Teilstücke; `docker logs` setzt sie wieder zusammen.

---

## G. Ereignisse des Ingests in der Rohdaten-DB

Was vor dem ersten Kontakt einer Nachricht mit der DB passiert, steht zum größten Teil schon in `raw_messages` (`ts_received`, `mqtt_dup`, `mqtt_retained`, `decode_note`). Zwei Lücken werden geschlossen, für die Auswertung in der Thesis:

| Variante | Tradeoff |
|---|---|
| nichts | kein Aufwand; Grund für `failed` und Verbindungsabbrüche gehen verloren |
| nur `imports.error` | schließt die Lücke bei `failed` |
| **`imports.error` + Verbindungsereignisse des `ingestor`** ✅ | dauerhaft und per SQL mit Messlücken und Latenzen vergleichbar. Neue Tabelle und Rechte. |
| alle Log-Einträge des Ingests in die DB | hat alle Nachteile einer Log-Tabelle (B2); der wichtigste Fall (DB weg) fehlt trotzdem |

### G1. `imports.error`

`error text NULL` mit `CHECK ((status = 'failed') = (error IS NOT NULL))`: lesbarer Grund, warum der SD-Importer eine Datei nicht lesen konnte. Wegen `file_hash UNIQUE` lässt sich eine solche Datei nicht erneut importieren; der Grund bleibt so nachvollziehbar. Verworfen: zusätzlich `error_code` (bei den wenigen Importen nicht nötig).

### G2. `ingest_events`

Ereignisse des MQTT-`ingestor`, eine Zeile pro Ereignis, nur `INSERT`. Gemeint ist die Verbindung des `ingestor` zum Broker, nicht die der Picos (die steht in `device_status`).

| Spalte | Typ | Inhalt |
|---|---|---|
| `id` | `bigint generated always as identity` PK | |
| `ts` | `timestamptz NOT NULL DEFAULT now()` | Zeitpunkt des Ereignisses im `ingestor`, explizit gesetzt (**angepasst durch ADR 0006**, vorher Zeitpunkt des Schreibens); gleiche Uhr wie `raw_messages.ts_received` |
| `ingest_run_id` | `uuid NOT NULL` | zufällige Kennung pro Prozesslauf, beim Start erzeugt; steht auch im `ctx` jeder Log-Zeile des Laufs |
| `event` | `text NOT NULL`, `CHECK (event IN ('start','stop','connected','disconnected'))` | |
| `reason` | `text NULL` | `ReasonCode` von paho als Text bei `connected`/`disconnected` |
| `session_present` | `boolean NULL`, `CHECK ((event = 'connected') = (session_present IS NOT NULL))` | aus der CONNACK |

**Wozu in der Auswertung:**

- `session_present = false` nach einer Neuverbindung: Der Broker hat die Session verloren, gepufferte Nachrichten sind weg. Das belegt Datenverlust auf der Seite der Pipeline, im Unterschied zu Lücken auf der Seite des Picos.
- Nachrichten, die nach einer Neuverbindung nachgeliefert werden, bekommen `ts_received` erst bei der Zustellung; die Übertragungslatenz (`architecture.md` §4.5) ist für sie verfälscht. Die Intervalle machen sie erkennbar.
- Abstürze und Neustarts des Dienstes erklären Lücken.

| Teilfrage | Gewählt | Verworfen |
|---|---|---|
| Datenmodell | Ereignisse, nur `INSERT`, Intervalle per View: passt zu den Rechten von `ingestor` und zu Prinzip 3; Absturz und verlorenes Ereignis bleiben unterscheidbar | Intervall-Zeilen mit `UPDATE` beim Trennen (Absturz und verlorenes Ereignis sehen aus wie eine bestehende Verbindung; nachträgliche Änderung) |
| Umfang | MQTT (`connected`, `disconnected`) und Prozess (`start`, `stop`) | nur MQTT (Abstürze nicht erkennbar); zusätzlich DB-Ausfälle (nur aus einem Puffer nachträglich schreibbar) |
| Schreiben | **(angepasst durch ADR 0006)** über die Queue des Writer-Threads, in der Transaktion des nächsten Batches, `ts` vom `ingestor` im Callback. Gleiche Zeitbasis und Reihenfolge wie `raw_messages.ts_received` (wichtig für `ingest_connections`); ein DB-Ausfall verliert kein Ereignis; ein Absturz verliert höchstens Ereignisse der letzten ≤ 1 s, die View zeigt dann `crash`. `start` schreibt der Hauptthread beim Start, `stop` der Writer nach dem Leeren der Queue | direkt, `ts DEFAULT now()` (ursprüngliche Entscheidung: verliert Ereignisse bei DB-Ausfall, `ts` ist Schreibzeit statt Ereigniszeit); eigener Thread mit zweiter Verbindung (Ereignisse gehen bei DB-Ausfall verloren, zwei Verbindungen setzen denselben Gauge `pipeline_db_connected`); direkt im paho-Callback (blockiert den Netzwerkthread) |
| Gescheiterte Verbindungsversuche | nicht gespeichert, nur im Log (D2) | eigenes Ereignis `connect_failed` (eine Zeile alle paar Sekunden, solange der Broker weg ist) |
| `reason` | Text: lesbar | Zahl; beides |

**Einordnung:** `ingest_events` sind Originaldaten wie `raw_messages`, keine Projektion. Die Tabelle wird beim Neuaufbau nicht geleert ([ADR 0003, F](0003-ingest-elt.md#f-neuaufbau)). Normale Tabelle, keine Hypertable (wenige Zeilen).

**Rechte:** `ingestor` bekommt `INSERT`; `evaluator`, `grafana_ro` und `processor` lesen über die Default Privileges.

### G3. View `ingest_connections`

Rechnet aus den Ereignissen (geordnet nach `ts`, `id`, per `lead()`) die Verbindungsintervalle:

| Spalte | Inhalt |
|---|---|
| `ingest_run_id` | |
| `connected_from` | `ts` des `connected` |
| `session_present` | aus dem `connected` |
| `connected_until` | `ts` des folgenden `disconnected`; `NULL`, wenn offen oder unbekannt |
| `end_kind` | `disconnected` (Trennung empfangen), `crash` (nächstes Ereignis ist ein `start` ohne vorheriges `stop`), `lost` (nächstes Ereignis ist ein weiteres `connected` oder ein `stop`, das Trennungsereignis ging verloren); `NULL` = noch verbunden |
| `end_before` | bei `crash`/`lost`: `ts` des nächsten Ereignisses (obere Grenze) |
| `end_after` | bei `crash`/`lost`: `ts_received` der letzten MQTT-Nachricht in `raw_messages` zwischen `connected_from` und `end_before` (untere Grenze; bis dahin bestand die Verbindung sicher); `NULL`, wenn in diesem Zeitraum keine Nachricht kam |

Annahme: Es läuft immer nur ein `ingestor`.

---

## H. Aufbewahrung und Geheimnisse

- **Logs sind flüchtig:** Sie leben, solange die Rotation reicht. Mit A1 stehen fast nur Dienstereignisse darin; 30 MB reichen lange. Was die Thesis dauerhaft braucht, steht in `raw_processing`, `imports`, `ingest_events`. Log-Ausschnitte als Beleg müssen von Hand gesichert werden (`docker logs <dienst> > datei.jsonl`).
- **Keine Geheimnisse im Log:** Passwörter bleiben `SecretStr`; Konfiguration wird beim Start nur so ausgegeben. Fehlermeldungen von pydantic-settings nennen nur die Namen fehlender Einstellungen, nicht die Werte (wie bisher in `pipeline.migrate`).
- **Mindestlänge für Passwörter:** Alle DB-Passwörter (`RAW_DB_*PASSWORD`, `RESULTS_DB_*PASSWORD`) brauchen mindestens 6 Zeichen (`Password` in `common/config/db.py`). Sonst würde eine leere Variable, etwa aus `.env.example`, beim Bootstrap das Passwort der Rolle löschen, und die Rolle könnte sich nicht mehr anmelden. `load()` bricht mit Name und Grund ab (z. B. `RAW_DB_PASSWORD (mindestens 6 Zeichen)`), ohne die DB anzufassen.

---

## Anforderungen an die Umsetzung

- **SIGTERM-Handler** in allen Diensten: `docker compose stop` schickt SIGTERM, Python beendet sich sonst ohne Aufräumen. Ohne Handler fehlt das `stop`-Ereignis, und jeder normale Stopp sähe in `ingest_events` wie ein Absturz aus. Docker wartet standardmäßig 10 s bis SIGKILL.
- **`contextvars` und Threads:** Ein neuer Thread erbt den Kontext von `log_context()` nicht. Den Kontext setzt der Thread, der loggt (paho-Callbacks laufen im Netzwerk-Thread von paho); Felder für den ganzen Prozess über `bind_process_context()`.
- **Ereignisse aus paho-Callbacks:** `on_connect`/`on_disconnect` legen das Ereignis mit Zeitstempel in die Queue des Writer-Threads, der es im nächsten Batch schreibt (G2, [ADR 0006](0006-mqtt-ingest.md)).

## Offene Punkte

- Weitere Prometheus-Metriken: festgelegt in [ADR 0005](0005-metriken.md); der Zähler heißt dort `pipeline_log_messages_total`.
- Umgesetzt (2026-10-02, direkt in den bestehenden Migrationen nach ADR 0001, E1): `imports.error` und `ingest_events` in `002`, View `ingest_connections` in `005`, `INSERT` für `ingestor` in `006`; Rotation in `compose.yaml`; Scrape-Ziel `processor:8000` in `prometheus.yml`. Code: `src/pipeline/common/log.py` (`setup_logging()`, `JsonFormatter`, `log_context()`, `bind_process_context()`, `exception_type_name()`, `Outage` für D3, Zähler `pipeline_log_messages_total`), `common/config/` (`pipeline.py`, `network.py`, `db.py`, `load()`), `common/db.py` (`connect()`), `version.py`; `pipeline.migrate` umgestellt (Logging, Settings, Verbindungen); Tests in `tests/unit/test_log.py` und `tests/unit/test_config.py`. Die Teile in den Diensten (Ereignisse aus D2, `ingest_events`, SIGTERM, `enable_logger()` für paho) kommen mit deren Implementierung.
- **Namen** `ingest_events`, `ingest_connections`, `end_kind`, `end_before`, `end_after`, `ctx`, `exc_type`, `stack` (Aufrufstapel bei `stack_info=True`), Modul `common/log.py` sind Vorschläge.
