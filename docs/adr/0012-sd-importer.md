# ADR 0012: SD-Importer (`sd-importer`)

Stand: 2026-10-20
Status: umgesetzt (2026-10-22) nach [`plan-sd-import.md`](../plan-sd-import.md); Befunde aus der Umsetzung in E2 und unter „Folgen“

Legt fest, wie Dateien von der SD-Karte eines Pico in die Rohdaten-DB gelangen: wie der Importer läuft, wie er neue Dateien erkennt, in welcher Reihenfolge er archiviert und schreibt und welche Dateien und Zeilen er annimmt. Grundlage: [`architecture.md`](../architecture.md) §4.4 (SD-Importer), [ADR 0002](0002-rohdaten-db-spalten.md) (`imports`, `raw_messages`), [ADR 0003](0003-ingest-elt.md) D (eine Transaktion pro Datei, Abschluss durch `processor`) und der dort offene Punkt zum SD-Importer, [ADR 0004](0004-logging.md) (Log-Ereignisse), [ADR 0005](0005-metriken.md) B3 (Metriken), [ADR 0006](0006-mqtt-ingest.md) (gemeinsame Bausteine `decode.py`, `raw_store.py`, Ersatzzeile), [ADR 0008](0008-backup.md) H (Archiv als zweite Quelle, Betriebsregel für die Karte), [ADR 0009](0009-processor.md) (Abschluss der Importe, `imported_at` = `ts_received`), [ADR 0011](0011-befehls-bridge.md) (Muster für einen HTTP-Endpunkt aus Grafana). Punkte in diesen Dokumenten, die sich dadurch ändern, sind dort mit **(angepasst durch ADR 0012)** markiert.

Das Dateiformat der Firmware (Aufteilung pro Messreihe oder Boot, Dateiname, Typen auf der Karte) steht noch nicht fest. Die Entscheidungen hier hängen davon nicht ab: Der Importer liest JSONL-Zeilen, ohne sie zu parsen.

## Überblick

| Bereich | Entscheidung |
|---|---|
| Betrieb | Dienst `sd-importer` überwacht `data/sd_inbox/` **und** eine CLI, die direkt importiert; gemeinsamer Kern (A1) ✅ |
| Ort der CLI | nur im Container: `tools/dev.py sd-import <pfad>` bindet den Pfad nur lesend ein und startet den Container (A2) ✅ |
| Grafana (später) | HTTP-Endpunkt im `sd-importer`, `/Volumes` nur lesend eingebunden; Muster wie ADR 0011 (A3) ✅ Richtung, Umsetzung später |
| Erkennung | watchdog-Ereignisse **und** Polling als Sicherheitsnetz (B1) ✅ |
| Fertig kopiert | `*.part` ignorieren **und** Stillstand von Größe und mtime abwarten (B2) ✅ |
| Reihenfolge | Archiv (kopieren, fsync, atomar umbenennen) → DB-Transaktion → aus der Inbox löschen (C1) ✅ |
| Bekannter Hash | Datei nach `data/sd_inbox/known/` verschieben (C2) ✅ |
| Archiv | `data/archive/<Importdatum>/<Hash-Präfix>_<Originalname>`, schreibgeschützt (`0444`) (C3) ✅ |
| Karte | wird nie verändert; nur Dateien in der Inbox werden verschoben oder gelöscht (C4) |
| Dateien | rekursiv `*.jsonl`; versteckte Dateien und AppleDouble (`._*`) ignorieren; andere Dateien: WARNING, liegen lassen (D1) ✅ |
| Leerzeilen | überspringen, auch wenn sie erst nach dem Entfernen der NUL-Bytes leer sind; `line_no` = Zeilennummer der Datei, `lines_total` = `line_no` der letzten angelandeten Zeile (D2) ✅ |
| Leere Datei | `failed` mit „Datei leer“ (D3) ✅ |
| `raw_messages.device_id` | `NULL` bei SD-Zeilen (D4) ✅ |
| Abgelehnte Zeile | Ersatzzeile (Base64) wie beim MQTT-Ingest, gefunden durch Halbieren (E1) ✅ |
| Testdaten | `picosim` schreibt SD-Dateien, nur gegen Test-DBs und temporäre Ordner (F1) ✅ |

---

## A. Betrieb

### A1. Dienst und CLI

| Variante | Tradeoff |
|---|---|
| Dienst; die CLI legt Dateien nur in die Inbox | Ein Codepfad; Metriken und Logs wie bei den übrigen Diensten. Das Ergebnis sieht man nur in Grafana bzw. im Log. |
| **Dienst und eine CLI, die direkt importiert** ✅ | So in architecture.md §4.4 angelegt. Die CLI zeigt das Ergebnis je Datei sofort. Zwei Einstiege in denselben Kern; CLI-Läufe haben keine Metriken (ADR 0005, A). Dienst und CLI können dieselbe Datei gleichzeitig importieren: `file_hash UNIQUE` lässt nur einen gewinnen, der andere behandelt die `UniqueViolation` als „bekannt“ (C2); das Archiv ist idempotent (C3). |
| nur CLI | Kein Dauerdienst. Inbox und `pipeline_sd_inbox_files` entfallen; man muss jedes Mal selbst importieren. |

Der Kern (`import_file`) nimmt einen Pfad und liefert das Ergebnis (`landed` mit `import_id` und `lines_total`, `known`, `failed` mit Grund). Er kennt weder Inbox noch Terminal, damit ihn Dienst, CLI und später ein HTTP-Handler (A3) gleich aufrufen.

### A2. Ort der CLI: im Container

| Variante | Tradeoff |
|---|---|
| **Container über `tools/dev.py`** ✅ | `uv run tools/dev.py sd-import <pfad>…` bindet jeden Pfad nur lesend unter `/import/…` ein und startet `docker compose run --rm sd-importer python -m pipeline.sd_import import …`. Gleicher Code, gleiche Rolle (`ingestor`), gleiche Pfade für das Archiv wie der Dienst und der spätere Grafana-Endpunkt. Startet einen Container je Aufruf (einige Sekunden). |
| auf dem Host per `uv` | Liest `/Volumes/…` direkt. Zweiter Weg mit eigener Umgebung: DB über `127.0.0.1:5432`, `ingestor`-Passwort aus `.env`, Schreibrecht auf `data/archive/`; den Grafana-Endpunkt kann er nicht nutzen. |

Die CLI nimmt Dateien und Ordner (rekursiv, mit dem Filter aus D1). Exit-Code 0, wenn jede Datei `landed` oder `known` ist, sonst 1.

### A3. Später: Import aus Grafana

Ein Klick in Grafana löst immer etwas im Docker-Stack aus, die Karte steckt aber im Host. Damit ein Button importieren kann, muss die Karte für einen Container sichtbar sein.

| Variante | Tradeoff |
|---|---|
| **HTTP-Endpunkt im `sd-importer`** ✅ (Richtung) | FastAPI wie die Befehls-Bridge, aufgerufen über eine Infinity-Datenquelle mit Token, kein Host-Port (ADR 0011, E). `/Volumes` wird nur lesend eingebunden; der Endpunkt listet gefundene `*.jsonl` und ruft für die gewählten Dateien den Kern auf. Ob eine **nach** dem Containerstart eingesteckte Karte unter OrbStack im Mount erscheint, ist zu prüfen; unter Windows ist der Mount ein Laufwerksbuchstabe (Pfad als Umgebungsvariable). |
| Endpunkt in der `cmd_bridge`, die weitergibt | Datenquelle und Token gibt es schon. Die Bridge bekäme eine fremde Aufgabe; zwei Dienste hängen zusammen. |
| kein Button: Keyboard Maestro kopiert die Karte beim Einstecken in die Inbox | Keine Klicks. Nur macOS, Konfiguration außerhalb des Repos, keine Auswahl. |

Umgesetzt wird der Endpunkt in einem eigenen Schritt nach dem Importer; dieser ADR legt nur fest, dass der Kern dafür aufrufbar bleibt (A1).

## B. Erkennung neuer Dateien

Schließt den offenen Punkt aus ADR 0003 „Erkennung neuer Dateien (watchdog-Events oder Polling, wann ist eine Datei fertig kopiert)“.

### B1. Ereignisse und Polling

| Variante | Tradeoff |
|---|---|
| nur watchdog-Ereignisse (inotify im Container) | Reagiert sofort. Ob Ereignisse über den Bind-Mount von macOS (OrbStack) bzw. später Windows ankommen, ist nicht garantiert. |
| nur Polling | Funktioniert auf jedem Mount; bis zu einem Intervall Verzug. |
| **Ereignisse und Polling** ✅ | Ereignisse für die schnelle Reaktion, ein Scan beim Start und in festem Abstand als Sicherheitsnetz. Beide melden dieselbe Datei; eine Warteliste je Pfad sorgt dafür, dass eine Datei nicht zweimal gleichzeitig läuft. Mehr Code. |

Der Verzug des Pollings spielt für SD-Daten keine Rolle: Der `processor` findet SD-Zeilen ohnehin über ein Fenster von 10 min (ADR 0009, B1).

### B2. Fertig kopiert

| Variante | Tradeoff |
|---|---|
| nur Stillstand (Größe und mtime eine Zeit lang unverändert) | Keine Absprache. Stockt eine Kopie länger, wird eine halbe Datei importiert: Die vollständige kommt später mit anderem Hash, der `processor` markiert die überlappenden Zeilen als `duplicate`, der erste Import endet `incomplete`. |
| nur `*.part`-Konvention | Atomar, aber nur, wenn ein Werkzeug kopiert, nicht beim Ziehen im Finder. |
| **`*.part` ignorieren und Stillstand abwarten** ✅ | Deckt Handkopie und Werkzeug ab. |

Die Prüfung gilt nur für die Inbox. Die CLI und der spätere Endpunkt lesen von einem nur lesend eingebundenen Pfad, der sich während des Imports nicht ändert.

## C. Ablauf und Archiv

Schließt den offenen Punkt aus ADR 0003 „Reihenfolge von Archiv, DB-Transaktion und Löschen aus der Inbox“.

### C1. Reihenfolge

| Variante | Tradeoff |
|---|---|
| **Archiv → DB → aus der Inbox löschen** ✅ | Es gibt nie eine `imports`-Zeile ohne Archivdatei. Die Datei wird in eine temporäre Datei im Archiv kopiert (dabei gehasht), mit fsync gesichert und atomar umbenannt; die Zeilen für die DB liest der Importer **aus der Archivdatei**, sodass `raw_messages` genau das Archivierte enthält. Absturz nach dem Archivieren: Ein neuer Versuch findet dieselbe Archivdatei und schreibt sie nicht neu. Absturz nach dem Commit: Die Datei liegt noch in der Inbox, ihr Hash ist bekannt (C2). Kurz doppelter Speicherplatz. |
| DB → Archiv → löschen | `archive_path` kann nach einem Absturz ins Leere zeigen; widerspricht „Original immer im Archiv“ (ADR 0008, H). |
| zuerst aus der Inbox ins Archiv verschieben → DB | Schnell (`rename`). Scheitert die DB, liegt die Datei nur im Archiv und nichts versucht es erneut; bräuchte einen Abgleich Archiv ↔ `imports` beim Start. |

Ein bekannter Hash wird **vor** dem Umbenennen erkannt; die temporäre Datei wird dann gelöscht, das Archiv bekommt keine zweite Kopie.

### C2. Bekannter Hash

| Variante | Tradeoff |
|---|---|
| aus der Inbox löschen, INFO | Die Inbox bleibt leer; sichtbar nur im Log. |
| **nach `data/sd_inbox/known/` verschieben** ✅ | Man sieht, welche Dateien schon importiert waren. Der Ordner muss von Hand geleert werden; der Scan und `pipeline_sd_inbox_files` lassen ihn aus. |
| liegen lassen, WARNING | Hinweis bleibt; die Datei wird jede Runde neu gehasht, der Gauge steht dauerhaft über 0. |

Gilt auch für eine `UniqueViolation` beim Schreiben (gleichzeitiger Import durch die CLI). Bei der CLI meldet der Kern `known`; die Quelle bleibt unverändert (C4).

### C3. Archiv

| Variante | Tradeoff |
|---|---|
| `<sha256>.jsonl` | Eindeutig und idempotent; der Name sagt ohne `imports.file_name` nichts. |
| **`<Importdatum>/<Hash-Präfix>_<Originalname>`** ✅ | Lesbar und eindeutig. Lange Namen. Importieren CLI und Dienst dieselbe Datei kurz vor und nach Mitternacht, können zwei Archivdateien entstehen, aber nur eine `imports`-Zeile; die zweite ist verwaist und harmlos. |
| `<Importdatum>/<Originalname>` | Lesbar; gleiche Namen von zwei Karten am selben Tag kollidieren. |

Archivdateien sind **schreibgeschützt (`0444`)** ✅: Sie lassen sich nicht versehentlich ändern; löschen bleibt über die Rechte des Ordners möglich. Verworfen: normale Rechte (Unveränderlichkeit nur per Konvention und Backup).

Vorschläge für die Einzelheiten: Datum in UTC (`YYYY-MM-DD`), Präfix aus 12 Hex-Zeichen, `archive_path` relativ zu `data/archive/` gespeichert. Liegt am Zielpfad schon eine Datei mit anderem Inhalt (praktisch ausgeschlossen bei 12 Hex-Zeichen), bricht der Import der Datei ab, statt zu überschreiben.

### C4. Die Karte bleibt unverändert

Folge aus A2, A3 und C2: Verschoben oder gelöscht werden nur Dateien in der Inbox. Pfade für die CLI und den späteren Endpunkt sind nur lesend eingebunden. Das passt zur Betriebsregel aus ADR 0008, H: Eine Karte wird erst gelöscht, wenn ihre Datei im Archiv und in einer Sicherung bei Hetzner liegt.

## D. Dateien und Zeilen

### D1. Welche Dateien

| Variante | Tradeoff |
|---|---|
| **rekursiv `*.jsonl`; versteckte Dateien (`.*`, darunter AppleDouble `._*` und `.DS_Store`) ignorieren; andere Dateien: WARNING einmal je Datei und Prozess, liegen lassen** ✅ | Klare Regel. Wählt die Firmware eine andere Endung, ist der Filter nachzuziehen. |
| jede nicht versteckte Datei | Robust gegen jede Endung. Fremddateien landen als `error/json` dauerhaft in `raw_messages`. |
| festes Namensmuster nach Absprache mit der Firmware | Prüft früh, hängt an der noch offenen Firmware. |

macOS legt auf FAT/exFAT-Karten zu jeder Datei eine AppleDouble-Datei `._name` an. Mit der Endung `.jsonl` käme sie durch einen einfachen Filter und landete als Binärdaten unveränderlich in `raw_messages`. Ausgenommen sind außerdem `known/` und `*.part` (B2).

### D2. Zeilen

Eine Zeile endet mit `\n`. Ein `\n` am Dateiende beendet nur die letzte Zeile; ein Rest ohne `\n` am Ende ist eine Zeile (möglicherweise abgeschnitten). Jede Zeile läuft durch `decode_payload()` (NUL-Bytes entfernen, ungültiges UTF-8 ersetzen, `decode_note`).

| Variante | Tradeoff |
|---|---|
| **leere Zeilen überspringen** ✅ (auch solche, die nur aus Leerraum bestehen oder nach dem Entfernen der NUL-Bytes leer sind) | Kein Müll in `raw_messages`; ein NUL-Block nach einem Stromausfall erzeugt keine Fehlerzeile. `line_no` bleibt die Zeilennummer der Datei (ab 1), mit Lücken. Übersprungenes steht nur im Log und in einer Metrik; das Original liegt im Archiv. |
| jede Zeile anlanden | Byte-treu und einfach; jede Leerzeile wird `error/json` und verfälscht `imports_summary`. |

**`lines_total` = `line_no` der letzten angelandeten Zeile**, nicht die Zahl der Zeilen der Datei. Nur so stimmt die Prüfung des `processor` auf eine abgeschnittene letzte Zeile (`line_no = lines_total` mit `error_stage = json`, ADR 0009, D). Vorschlag: `\r` vor dem `\n` bleibt im `payload` (JSON-Leerraum, byte-treu).

### D3. Leere Datei

| Variante | Tradeoff |
|---|---|
| `landed` mit `lines_total = 0`, der `processor` setzt sofort `complete` | Einheitlich; „complete“ ist für eine leere Datei irreführend. |
| **`failed` mit `error` = „Datei leer“** ✅ | Sichtbar als Problem. |
| ignorieren, WARNING | Keine Spur in der DB. |

„Leer“ heißt: Nach D2 bleibt keine Zeile übrig, auch bei einer Datei aus Leerzeilen oder NUL-Bytes (Auslegung, 2026-10-20). Eine `failed`-Datei wird trotzdem archiviert (`archive_path NOT NULL`). Alle Dateien mit 0 Byte haben denselben Hash; ab der zweiten gelten sie als bekannt (C2).

**Folge für `failed`:** Eine Datei, die sich gar nicht lesen lässt (I/O-Fehler, fehlende Rechte), hat keinen Hash und lässt sich nicht archivieren, kann also keine `imports`-Zeile bekommen (`file_hash`, `archive_path` sind `NOT NULL`). `failed` entsteht damit nur noch bei „Datei leer“. Eine unlesbare Datei bleibt liegen: ERROR einmal je Datei und Prozesslauf, neuer Versuch im nächsten Scan; die CLI endet mit Exit 1.

### D4. `raw_messages.device_id`

| Variante | Tradeoff |
|---|---|
| **`NULL` bei SD-Zeilen** ✅ | Der Importer parst nicht (ELT, ADR 0003; wie bei `imports.device_id` in ADR 0003, D2). Gerätebezogene Abfragen auf Rohdaten gehen über `raw_processing`. |
| aus dem Dateinamen | Ohne Parsen, nur mit einem Namensmuster der Firmware (D1). |
| `dev` aus jeder Zeile lesen | Bequem; parst doch im Importer. |

`ts_received` aller Zeilen und `imports.imported_at` sind derselbe Zeitpunkt, gesetzt beim Beginn der Transaktion (ADR 0009, offener Punkt); `topic`, `mqtt_dup` und `mqtt_retained` sind `NULL`.

## E. Fehler

### E1. Abgelehnte Zeile

Nach `decode_payload()` sollte die DB keine Zeile mehr ablehnen. Falls doch:

| Variante | Tradeoff |
|---|---|
| **Ersatzzeile wie beim MQTT-Ingest** ✅ (`fallback_message`: `payload` = Base64 der Originalbytes, `decode_note` mit Grund und SQLSTATE) | Einheitlich; die Datei landet vollständig. `COPY` bricht bei einer abgelehnten Zeile ab, deshalb wird blockweise in Savepoints geschrieben und ein abgelehnter Block halbiert, bis die Zeile gefunden ist. |
| ganze Datei `failed` | Einfach. Der Hash ist dann für immer gesperrt, und `ingestor` darf die Zeile nicht löschen; wiederholen ginge nur von Hand als `migrator`. |

Scheitert auch die Ersatzzeile, wird die ganze Transaktion zurückgerollt: ERROR, die Datei bleibt liegen (nicht `failed`, damit der Hash frei bleibt).

### E2. Übrige Fehler (Vorschlag, wie bei den anderen Diensten)

| Fall | Verhalten |
|---|---|
| DB nicht erreichbar | Rollback, neu verbinden mit Backoff (`DbOutage`, ADR 0004 D3), dieselbe Datei erneut; die Archivdatei bleibt und wird wiederverwendet |
| Schema-, Rechte- oder Programmfehler | Dienst: 5 Versuche (1, 2, 4, 8, 16 s), dann CRITICAL und Ende mit Exit 1; CLI: Exit 1 |
| Archivieren scheitert (Platte voll, Rechte) | ERROR, nichts in der DB, Datei bleibt liegen, neuer Versuch im nächsten Scan |
| SIGTERM während eines Imports | Transaktion zurückrollen, Datei bleibt liegen, Exit 0 |

Vorschlag war: kein Advisory-Lock, weil `file_hash UNIQUE` doppelte Importe ohnehin ausschließt (A1).

**Befund bei der Umsetzung (2026-10-22):** Der Integrationstest „Gleichzeitig“ lief in einen Deadlock. Das wartende `INSERT` des zweiten Imports hält eine Sperre auf `imports`, während das `COPY` des ersten beim Anlegen eines neuen Chunks von `raw_messages` (TimescaleDB kopiert den Fremdschlüssel auf `imports` in den Chunk) eine stärkere Sperre auf `imports` braucht. PostgreSQL bricht einen der beiden ab (`DeadlockDetected`, für die Dienste ein vorübergehender Fehler mit irreführendem „Verbindung verloren“). Deshalb nimmt `land_file` vor dem `INSERT` eine **transaktionsgebundene Advisory-Sperre je Hash** (`pg_advisory_xact_lock`, Schlüssel aus den ersten 16 Hex-Zeichen): Der zweite wartet vor dem `INSERT`, ohne Sperre auf `imports`, und bekommt danach sauber die `UniqueViolation` (C2). Kein neues Recht nötig.

## F. Testdaten

| Variante | Tradeoff |
|---|---|
| **`picosim` schreibt SD-Dateien, nur in getrennter Umgebung** ✅ | Durchgehender Test `picosim` → Datei → Importer → `processor` gegen das Manifest, mit den SD-Störungen aus `plan-simulator.md` §6. Simulierte Dateien gelangen nie nach `data/archive/` oder in die echte DB: nur Test-DBs (testcontainers) und temporäre Ordner. Das Dateiformat ist geraten, bis die Firmware es festlegt. |
| Kennzeichnung im Dateinamen, in `imports` oder über die Geräte-ID | Würde simulierte Daten auch im laufenden Stack erkennbar machen. Verworfen zugunsten der strikten Trennung. |

Folge: Einen Ende-zu-Ende-Test des SD-Wegs gegen den laufenden Stack (wie `run_e2e.py` für MQTT) gibt es nicht; er bräuchte ein eigenes Compose-Projekt.

---

## Folgen

- `src/pipeline/sd_import/` mit Kern, Inbox-Dienst und CLI; Dienst `sd-importer` in `compose.yaml` (Rolle `ingestor`, Volumes `data/sd_inbox` und `data/archive`), Scrape-Ziel in `prometheus.yml`, Befehl `tools/dev.py sd-import`.
- `lines_total` bedeutet „`line_no` der letzten angelandeten Zeile“ (ADR 0002); `failed` entsteht nur bei „Datei leer“ (ADR 0003, D1).
- ADR 0005, B3 bekommt `known` als Wert von `status` und zwei Zähler (übersprungene Zeilen, Ersatzzeilen).
- ADR 0004, D2 bekommt Log-Ereignisse für bekannte Dateien, fremde Dateien, unlesbare Dateien und übersprungene Zeilen; `plan-simulator.md` §6 „Nullbytes am Dateiende“: Steht der NUL-Block nach einem `\n`, wird die Zeile übersprungen statt mit `decode_note` angelandet. Beides wird mit der Umsetzung angepasst (`plan-sd-import.md`, 14).
- Keine Migration: `imports` und `raw_messages` haben alle nötigen Spalten, `ingestor` hat die Rechte.
- Umgesetzt (2026-10-22): `serve` nimmt `--inbox`, `--archive`, `--events/--no-events`, `--stable-s`, `--poll-s` (Standard aus den Konstanten; die Optionen braucht die Testumgebung). Die CLI nimmt eine direkt genannte Datei, wie sie ist, und filtert nur Ordner (D1). `setup_logging()` schreibt für die CLI nach stderr. `picosim` schreibt mit `--sd-dir` eine Datei je Boot (`<dev>/boot_<NNNN>.jsonl`, geratenes Format, F) und beschreibt sie im Manifest; Szenarien `lost_end_then_sd` und `sd_power_loss`.

## Messung (2026-10-22, Schritt 8 des Plans)

`uv run python benchmarks/sd_import/measure.py` (M-Serie-Mac, OrbStack, eigene TimescaleDB im Container; ein Pico, eine Messreihe über 24 h bei 1 Hz, Datei aus `picosim`):

| Größe | Wert |
|---|---|
| Datei | 87.945 Zeilen, 116,6 MB |
| `import_file` gesamt | 2,6 s (Archiv kopieren + hashen 0,12 s, Transaktion zählen + `COPY` 2,47 s) |
| Durchsatz Importer | ≈ 33.800 Zeilen/s, ≈ 45 MB/s; 0,9 s CPU |
| `processor` bis alle Zeilen verarbeitet | 35,1 s (≈ 2.500 Nachrichten/s, 12,3 s CPU); Import nach 35,4 s `complete` |

Die Transaktion liegt weit unter `PROCESSING_WINDOW_S` (600 s); der `processor` findet die Zeilen im Fenster, nicht erst im stündlichen Durchlauf (plan-sd-import.md, 5.3). Der Importer ist um eine Größenordnung schneller als der `processor`; die Erwartung aus dem Plan („wenige Sekunden“ bzw. „~25 s“) trifft zu.

## Offene Punkte

- Dateiformat der Firmware (Aufteilung, Namen, Endung); danach Filter (D1) und `SdSink` in `picosim` abgleichen.
- Ob watchdog-Ereignisse über den Bind-Mount unter OrbStack ankommen und ob der Container (UID 10001) im eingebundenen `data/` schreiben, umbenennen und `chmod` setzen kann; unter Linux-Hosts ggf. Besitzer der Ordner anpassen. **Stand 2026-10-22:** Der Dienst läuft im Stack (`healthy`, Scrape-Ziel `up`); die Prüfung mit einer echten Datei in `data/sd_inbox/` steht noch aus, weil sie Zeilen in der echten Rohdaten-DB hinterlässt. Kommen keine Ereignisse an, greift der Scan alle 30 s.
- Grafana-Endpunkt (A3): eingesteckte Karten im laufenden Container sichtbar? Schnittstelle, Rolle und Dashboard in einem eigenen Schritt.
- Ob ein Alarm auf eine stauende Inbox (`pipeline_sd_inbox_files` lange über 0) nötig ist.
- **Namen** (`known/`, `import_file`, Konstanten, Metriken) sind Vorschläge.
