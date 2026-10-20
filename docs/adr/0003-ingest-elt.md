# ADR 0003: Ingest als ELT

Stand: 2026-10-02
Status: angenommen, mit offenen Punkten (siehe Ende)

Baut auf [ADR 0001](0001-rohdaten-db.md) und [ADR 0002](0002-rohdaten-db-spalten.md) auf und legt fest, wie Nachrichten von MQTT und SD-Karte in die Rohdaten-DB gelangen. Punkte in ADR 0001 und ADR 0002, die sich dadurch ändern, sind dort mit **(angepasst durch ADR 0003)** markiert. Ergänzungen aus dem Logging-Konzept ([ADR 0004](0004-logging.md)) sind hier mit **(angepasst durch ADR 0004)** markiert.

## Überblick

| Bereich | Entscheidung |
|---|---|
| Paradigma | ELT: Die Ingest-Dienste landen nur Originale an, ein eigener Dienst `processor` schreibt alle Daten- und Metatabellen |
| Verarbeitungsstand | eigene Hypertable `raw_processing`, eine Zeile pro Nachricht in `raw_messages` |
| Bezug auf `raw_messages` | Trigger prüft die Existenz, Views prüfen die Semantik |
| Historie | keine: Schlüssel ohne Version, ein Neuaufbau leert die Tabelle |
| Ergebnis | `result`: `ok`, `duplicate`, `conflict`, `error`, `superseded`, `ignored`; `error_stage`: `json`, `schema`, `mapping`, `db` |
| Ungültige Bytes | Vermerk des Ingests in `raw_messages.decode_note` (vorher `parse_error`), Nachricht wird trotzdem verarbeitet |
| SD-Import | eine Transaktion pro Datei; den Abschluss macht `processor` |
| `imports` | Status `landed` → `complete`/`incomplete` (`failed` direkt); Zeilenzahlen außer `lines_total` per View; `device_id` entfällt |
| Rollen | `ingestor` nur noch `INSERT` auf `raw_messages` und `imports`; neue Rolle `processor` |
| Parser | `datenspec` (Submodul, derzeit v0.5.5; Pydantic-Modelle, Schema `v2`); `v1` wird nicht gelesen, es gab nie Daten damit |
| Neuaufbau | reproduzierbar: Pipeline-Zeitstempel aus `ts_received`; handgepflegte Daten in eigenen Tabellen; keine Handänderungen an Projektionen; `clock_corrections` gleicht `evaluator` wieder ab |
| Ende einer Messreihe | `runs.state` nur `running`/`finished`; `aborted` (Beleg) und `overdue` (Frist + 20 min) berechnet eine View |
| Migrationen | `001`–`006` werden direkt geändert, erlaubt bis zur ersten echten Messreihe (ADR 0001, E1) |

### Dienste

```
MQTT ─→ ingestor ─────┐
                      ├─→ raw_messages (+ imports) ─→ processor ─→ Daten- und Metatabellen
SD ───→ sd-importer ──┘                                  └──────→ raw_processing
```

| Dienst | Rolle | schreibt |
|---|---|---|
| `ingestor` (MQTT) | `ingestor` | `raw_messages` |
| `sd-importer` | `ingestor` | `imports`, `raw_messages`; Datei ins Archiv |
| `processor` | `processor` | alle Daten- und Metatabellen, `raw_processing`, `imports.status` |
| `evaluator` | `evaluator` | Ergebnis-DB, `clock_corrections` (unverändert) |

---

## A. Paradigma: ELT

| Variante | Tradeoff |
|---|---|
| **ELT** ✅ | Die Ingest-Dienste empfangen und speichern nur das Original; ein eigener Dienst parst, mappt und führt die Fachlogik aus (Platzhalter, Zustand der Messreihe, Anker). Das Original ist gesichert, bevor Logik läuft; es gibt **einen** Schreiber für Daten- und Metatabellen; ein Neuaufbau nutzt denselben Code wie der Normalbetrieb; die Fachlogik ist als reine Funktion über `raw_messages` testbar. Kostet einen dritten Dienst, eine Tabelle für den Verarbeitungsstand, Umbau von Schema und Rechten sowie einen neuen Ausfallmodus (`processor` steht, Grafana sieht keine neuen Daten). |
| ETL | Jeder Ingest-Dienst parst und schreibt selbst. Zwei Dienste, keine Schemaänderung. Zwei Schreiber, die parallel dieselben Boots und Messreihen anfassen (Rennen um Anker, Platzhalter, `aborted` → `finished`); die Fachlogik liegt im Schreibpfad, ein Fehler dort erzeugt falsche, unveränderliche Rohdaten; ein Parser-Absturz hält auch das Speichern der Originale an. |
| Log + Projektion | ETL mit späterem Neuaufbau-Befehl. Reparierbar wie ELT, aber ohne Entkopplung und weiterhin mit zwei Schreibern. |

**Robustheit:** Gegen Ausfälle der Infrastruktur (DB weg, Prozess stürzt ab) sind alle drei Varianten gleich robust; das bestimmt die Liefergarantie der Ingest-Dienste (offen). ELT ist robuster gegen eigene Logikfehler: Parser-Bugs, Abweichungen zwischen Schema und DB-`CHECK`s (siehe [`spec-aenderungen.md`](../spec-aenderungen.md) #4), Rennen zwischen Schreibern.

**Aufwand:** Mapping, Fachlogik, MQTT-Anbindung und Dateihandling sind in beiden Varianten gleich. ETL kostet zusätzlich die Rennfestigkeit zweier Schreiber (wenige, schwer testbare Stellen), ELT zusätzlich viele einzeln einfache Bausteine (Verarbeitungsstand, zweistufiger SD-Import, Rechte, Verzugs-Metrik) und den Umbau von ADR 0001/0002.

**Folgen:**
- Der Verzug von `processor` (älteste unverarbeitete Nachricht) wird überwacht und in Grafana alarmiert. Umgesetzt in [ADR 0005](0005-metriken.md#a4-verzug): Gauges aus `processor` und SQL-Alarm, getrennt nach `source`.
- „Der Ingestor“ in ADR 0001/0002 heißt jetzt, je nach Aufgabe, MQTT-Ingest bzw. SD-Importer (Anlanden) oder `processor` (alles andere).

---

## B. Verarbeitungsstand: `raw_processing`

### B1. Eigene Tabelle

| Variante | Tradeoff |
|---|---|
| **Eigene Tabelle** ✅ | `raw_messages` bleibt reines Insert-Only (Prinzip 3), klare Rechte, beim Neuaufbau leerbar ohne die Originale anzufassen; `raw_messages` lässt sich später gefahrlos komprimieren. Eine Tabelle mehr, ein Join für „unverarbeitet“. |
| Spalten in `raw_messages` mit spaltenweisem `UPDATE` | Keine neue Tabelle. Jede Zeile der größten Tabelle würde zweimal geschrieben (MVCC, Bloat), `UPDATE` auf komprimierten Chunks ist langsam, „unveränderlich“ gälte nur noch spaltenweise. |
| Aus den Zieltabellen ableiten | Keine neue Tabelle. Funktioniert nicht: Fehler und Duplikate haben keine Zielzeile, eine Nachricht erzeugt mehrere Zeilen, eine Zeile kann aus zwei Nachrichten stammen. |

„Unverarbeitet“ ist eine Nachricht in `raw_messages` ohne Zeile in `raw_processing` (Anti-Join). Ein Wasserstand („verarbeitet bis `id`“) ist verworfen: Beide Ingest-Dienste schreiben parallel, eine kleinere `id` kann nach einer größeren committen und würde übersprungen.

Vorübergehende Fehler (z. B. DB-Verbindung weg) erzeugen **keine** Zeile; die Nachricht bleibt unverarbeitet und wird beim nächsten Durchlauf wiederholt. Nur deterministische Fehler bekommen `result = error`.

### B2. Spalten

| Spalte | Typ | Inhalt |
|---|---|---|
| `raw_id` | `bigint NOT NULL` | `raw_messages.id` |
| `ts_received` | `timestamptz NOT NULL` | `raw_messages.ts_received`, Zeitspalte der Hypertable |
| `processed_at` | `timestamptz NOT NULL DEFAULT now()` | Verzug = `processed_at − ts_received` |
| `processor_version` | `text NOT NULL` | Version von `processor` inkl. Git-Commit; nur zur Information |
| `result` | `text NOT NULL`, `CHECK` | siehe [C1](#c1-result) |
| `error_stage` | `text NULL`, `CHECK` | siehe [C2](#c2-error_stage) |
| `error_code` | `text NULL` | maschinenlesbar: Pydantic-Fehlertyp, SQLSTATE oder Constraint-Name (z. B. `runs_end_after_start`); bei einer unerwarteten Ausnahme die voll qualifizierte Ausnahmeklasse, z. B. `builtins.KeyError` (**angepasst durch ADR 0004**) |
| `error` | `text NULL` | lesbare Meldung |
| `kind` | `text NULL` | `k` der Nachricht; `NULL`, wenn sie nicht so weit lesbar war. `raw_messages` hat keine Spalte dafür |
| `schema_version` | `smallint NULL` | `v` |
| `device_id` | `device_id_t NULL` | wie `raw_messages.device_id`; doppelt, damit die erste Kopie eines Duplikats per Index gefunden wird |
| `source` | `source_t NOT NULL` | wie `raw_messages.source`; doppelt aus demselben Grund |
| `boot_id` | `integer NULL` | `boot` |
| `run_id` | `integer NULL` | `run`; `NULL` außerhalb von Messreihen |
| `seq` | `integer NULL` | `seq` |
| `record_uuid` | `uuid NULL` | `id` von Laptop-Nachrichten (`cmd`, `session`, `annotation`, `tag`) |
| `duplicate_of` | `bigint NULL` | `raw_messages.id` der ersten Kopie bei `duplicate` und `conflict` |

Mit `device_id`, `source`, `kind`, `boot_id`/`run_id`, `seq` bzw. `record_uuid` steht der vollständige Schlüssel jedes Datensatzes in der Tabelle. Damit ist auch der Weg von einer Zeile in einer Datentabelle zurück zum Original ein direkter Join.

| Entscheidung | Verworfen |
|---|---|
| `kind`, `schema_version` aufnehmen | nur über JSON-Extraktion aus `raw_messages.payload` |
| `device_id`, `source` doppelt zu `raw_messages` | Suche nach der ersten Kopie per Join mit `raw_messages` über alle Chunks |
| `boot_id`, `run_id`, `seq`, `record_uuid` | kein Rückweg von Datenzeilen zum Original; `duplicate_of` bei Laptop-Nachrichten nicht füllbar |
| `duplicate_of` nur als `bigint` | zusätzlich `duplicate_of_ts_received`: gezielter Lookup in einem Chunk, eine Spalte mehr. `id` allein ist nicht per Unique-Index abgesichert (Hypertable), aber faktisch eindeutig (Identity) |
| – | `error_detail jsonb` (vollständige Pydantic-Fehlerliste), `effects` (ausgelöste Aktionen), Versuchszähler |

### B3. Schlüssel und Historie

PK `(raw_id, ts_received)`. `processor_version` gehört **nicht** zum Schlüssel; nach einem Deploy stehen alte Nachrichten mit der alten, neue mit der neuen Version in der Tabelle. Ein Neuaufbau leert die Tabelle.

| Variante | Tradeoff |
|---|---|
| **A: ohne Version bzw. Generation** ✅ | Eine Zeile pro Nachricht, Abfragen ohne Filter, konstante Größe. Ergebnisse früherer Stände gehen beim Neuaufbau verloren; die Originale bleiben, ein alter Stand ist mit altem Code neu berechenbar. |
| B: Generation des Neuaufbaus im Schlüssel | Klassifizierung jeder Nachricht in jedem Stand, aber ohne die alten Datentabellen. Filter auf die aktuelle Generation überall; +~10 % von `raw_messages` pro Neuaufbau. `processor_version` selbst taugt nicht als Schlüssel: Jeder Deploy würde einen kompletten Neuaufbau auslösen. |
| C: A + Zusammenfassung vor dem Neuaufbau | Zahlen pro `kind` × `result` × `error_code` bleiben erhalten. |
| D: A + Parquet-Export vor dem Neuaufbau | Alles pro Nachricht bleibt erhalten, außerhalb der DB. |

**Größe:** ~150–200 Byte pro Zeile inklusive Indizes, also etwa 10 % von `raw_messages` (~2 KB pro Nachricht, ADR 0001, D1). Eine 24-h-Messreihe bei 1 Hz mit MQTT- und SD-Kopie ergibt ~176.000 Nachrichten, ~30 MB.

### B4. Hypertable ohne FK

Hypertable auf `ts_received`, Chunk-Intervall 1 Tag wie `raw_messages`, `tsdb.columnstore = false` (ADR 0001, E1).

| Variante | Tradeoff |
|---|---|
| **Hypertable** ✅ | Chunks passen zu `raw_messages`, schneller Anti-Join, wächst gleichmäßig mit. Kein FK auf `raw_messages`: Fremdschlüssel zwischen zwei Hypertables unterstützt TimescaleDB nicht (Doku geprüft 2026-09-30). |
| Normale Tabelle | FK auf `raw_messages (id, ts_received)` möglich. Eine große, ungeteilte Tabelle mit der Wachstumsrate von `raw_messages`. |

### B5. Bezug auf `raw_messages`: Trigger + Prüf-Views

- **Trigger** (`BEFORE INSERT` auf `raw_processing`): prüft nur die Existenz von `raw_messages (id, ts_received)` und, falls gesetzt, von `duplicate_of` (nur über `id`, ein Lookup pro Chunk; Duplikate sind selten). Die Funktion gehört `migrator` und läuft mit den Rechten des Aufrufers; `processor` braucht dafür `SELECT` auf `raw_messages`.
- **Ein Trigger-Fehler ist ein Bug, keine Giftnachricht:** `processor` kann ihn nirgends vermerken und hält an (Alarm), statt die Nachricht zu überspringen. Im Log ist das CRITICAL (**angepasst durch ADR 0004**).
- **Prüf-Views** decken ab, was der Trigger nicht kann:
  - unverarbeitete Nachrichten mit Alter (die Richtung Original → Stand kann kein Constraint erzwingen),
  - Stand-Zeilen ohne Original (falls der Trigger umgangen wurde),
  - semantische Regeln für `duplicate_of`: dieselbe `source`, zeigt nicht auf eine Nachricht, die selbst `duplicate` ist (keine Ketten), `duplicate_of ≠ raw_id`.

| Variante | Tradeoff |
|---|---|
| **Trigger (Existenz) + Prüf-Views (Semantik)** ✅ | Existenz erzwungen, Semantik überwacht; ein Denkfehler in einer semantischen Regel hält die Verarbeitung nicht an. |
| Semantik zusätzlich im Trigger | Alles erzwungen. Jede Regel liest `raw_messages` zusätzlich; ein Fehler in einer Regel blockiert `processor`. |
| Nur durch `processor` bzw. nur Prüfabfrage | Kein Zusatzaufwand bzw. keine Wirkung auf den Schreibpfad. Fehler werden nicht verhindert. |

Löschen in `raw_messages` ist bereits über die Rechte ausgeschlossen (nur `migrator`, ADR 0001, D4); ein zusätzlicher Trigger dagegen ist verworfen, weil er manuelle Bereinigungen behindern würde.

---

## C. Ergebnis und Fehler

### C1. `result`

| Wert | Bedeutung |
|---|---|
| `ok` | verarbeitet und geschrieben |
| `duplicate` | Datensatz mit gleichem Schlüssel und gleichem Inhalt existiert bereits **aus derselben `source`** (QoS-1-Wiederholung, retained Zustellung, zweite SD-Kopie); `duplicate_of` zeigt auf die erste Kopie |
| `conflict` | gleicher Schlüssel, **anderer Inhalt**, derselben `source`: Hinweis auf einen Firmware-Fehler (z. B. doppelt vergebenes `seq`); die erste Kopie bleibt, `duplicate_of` zeigt auf sie |
| `error` | deterministischer Fehler, siehe `error_stage` |
| `superseded` | gültige zweite Quelle eines Datensatzes, der nur einmal gespeichert wird: `run` (`runs`) und `info` (`boots`). Die zuerst verarbeitete Quelle füllt die Zeile (ADR 0002, `runs`) |
| `ignored` | bewusst nicht übernommen, z. B. unbekanntes Topic |

- MQTT- und SD-Kopie sind **keine** Duplikate (ADR 0001, A3); `duplicate` und `conflict` gelten nur innerhalb derselben `source`. Die SD-Kopie eines per MQTT vorliegenden `data`-Datensatzes ist `ok`.
- Abweichender Inhalt zwischen den Quellen von `run` bzw. `info` wird nicht als `conflict` erkannt.

| Entscheidung | Verworfen |
|---|---|
| `superseded` und `ignored` getrennt | alles `ignored` (bewusst nicht übernommene Kopien und Fehlkonfiguration nicht unterscheidbar); zweite Quelle als `ok` und unbekanntes Topic als `error` |
| `conflict` als eigener Wert | Konflikte verschwinden still als Duplikat |
| `conflict` nur innerhalb einer Quelle | auch über Quellen hinweg für `run`/`info` |

### C2. `error_stage`

| Wert | Fehler beim |
|---|---|
| `json` | Lesen des JSON (auch abgeschnittene letzte SD-Zeile) |
| `schema` | Validieren gegen das Nachrichtenschema |
| `mapping` | Übertragen auf Tabellenzeilen, z. B. `dev` im Topic ≠ `dev` im Payload |
| `db` | Schreiben: `CHECK`, FK, Unique-Verletzung außerhalb der Duplikatlogik |

Verworfen: `network` (vorübergehende Fehler erzeugen keine Zeile, siehe B1; Empfangsfehler der Ingest-Dienste gehören in deren Prometheus-Metriken) und `decode` (siehe C3).

**(angepasst durch ADR 0004)** Eine **unerwartete Ausnahme im eigenen Code** (Bug, z. B. `KeyError` im Mapping) zählt als deterministischer Fehler: `result = error`, `error_stage` = Stufe, in der sie auftrat, `error_code` = voll qualifizierte Ausnahmeklasse, dazu ERROR mit Stacktrace im Log. Die Verarbeitung läuft weiter; nach dem Fix bringt ein Neuaufbau die Daten in Ordnung ([ADR 0004, A2](0004-logging.md#a2-unerwartete-ausnahmen-im-eigenen-code)). Fehler einzelner Nachrichten erscheinen sonst nicht im Log, nur in `raw_processing` und den Metriken (ADR 0004, A1).

### C3. Ungültige Bytes: `raw_messages.decode_note`

`raw_messages.parse_error` wird zu **`decode_note`** (`text NULL`). Die Ingest-Dienste müssen Bytes in Text wandeln, um `payload` (`text`) zu speichern; ersetzen oder entfernen sie dabei ungültige Bytes (z. B. Nullbytes am Ende einer SD-Datei nach einem Stromausfall), tragen sie ein, was sie verändert haben. `NULL` = `payload` ist byte-genau das Original.

`processor` verarbeitet solche Nachrichten **normal**. Gelingt es, ist das Ergebnis `ok`; scheitert es, zählt die Stufe, an der es scheitert. Der Vermerk bleibt in `raw_messages` sichtbar.

| Entscheidung | Verworfen |
|---|---|
| `text` mit Beschreibung der Änderung | `boolean`: verliert, was verändert wurde; bei MQTT gibt es kein Original im Archiv |
| Name `decode_note` | `parse_error` beibehalten: geparst wird erst in `processor`, der Name führt in die Irre |
| trotzdem verarbeiten | strikt ablehnen (harmlose Änderungen kosten gültige Messwerte); verarbeiten und trotzdem `error_stage = decode` setzen (`error_stage` hieße nicht mehr „woran es scheiterte“) |

---

## D. SD-Import

### D1. Eine Transaktion pro Datei

Der SD-Importer schreibt die `imports`-Zeile (Status `landed`) und alle Zeilen der Datei in `raw_messages` in **einer** Transaktion.

| Variante | Tradeoff |
|---|---|
| **Eine Transaktion** ✅ | Ein Import ist für `processor` ganz oder gar nicht sichtbar; `landed` heißt automatisch „vollständig angelandet“. Ein Absturz beim Anlanden hinterlässt nichts, auch keinen Hash, ein erneuter Versuch klappt. Eine 24-h-Datei bei 1 Hz (~86.000 Zeilen, ~170 MB) ist für eine Transaktion unkritisch, die Zeilen werden gestreamt. `processor` beginnt erst nach der ganzen Datei. |
| Blöcke + Fertig-Marker (`landing` → `landed`) | Beliebig große Dateien, Verarbeitung beginnt früher. Nach einem Absturz liegen Teilimporte unveränderlich in `raw_messages`; der Importer muss fortsetzen können (gleicher Hash, `line_no` überspringen), sonst hängt der Import für immer. |

Damit ist das Problem „`file_hash` ist `UNIQUE`, ein Import mit `failed` lässt sich nie wiederholen“ für Abstürze gelöst. `failed` schreibt der Importer nur noch bei deterministischen Fehlern (Datei gar nicht lesbar); dann entstehen keine `raw_messages`-Zeilen. **(angepasst durch ADR 0012)** Eine unlesbare Datei hat keinen Hash und kein Archiv, kann also keine `imports`-Zeile bekommen; sie bleibt liegen und wird erneut versucht. `failed` entsteht nur noch bei „Datei leer“ ([ADR 0012, D3](0012-sd-importer.md#d3-leere-datei)).

### D2. `imports` in zwei Stufen

| Status | gesetzt von | Bedeutung |
|---|---|---|
| `landed` | SD-Importer | vollständig angelandet, Verarbeitung ausstehend |
| `failed` | SD-Importer | Datei ließ sich nicht verarbeiten, keine Zeilen angelandet. **(angepasst durch ADR 0012)** nur „Datei leer“ |
| `complete` | `processor` | alle Zeilen verarbeitet, Ende-Datensatz der Messreihe vorhanden, letzte Zeile nicht abgeschnitten. **(angepasst durch ADR 0009)** Das Ende muss **in dieser Datei** stehen, für jede Messreihe der Datei |
| `incomplete` | `processor` | alle Zeilen verarbeitet, aber kein Ende-Datensatz oder letzte Zeile abgeschnitten (`line_no = lines_total` mit `error_stage = json`) |

| Entscheidung | Verworfen |
|---|---|
| Nur `lines_total` gespeichert (kennt der Importer); die übrigen Zahlen per View aus `raw_messages` (`import_id`) und `raw_processing`, aufgeteilt nach `result` | `lines_ok`, `lines_error`, `lines_duplicate` gespeichert: nach einem Neuaufbau veraltet, passen nicht zu den neuen `result`-Werten |
| `imports.device_id` entfällt; per View aus den Stand-Zeilen des Imports | von `processor` nachtragen (gespeicherte Ableitung); Importer liest `dev` aus der ersten Zeile (parst doch wieder, zwei Schreiber auf `devices`) |

Der Importer braucht damit nur `INSERT` auf `imports`; `processor` bekommt `UPDATE (status)`.

### D3. Abschluss durch `processor`

Ein Import mit `landed` ist fertig, wenn keine seiner `raw_messages`-Zeilen mehr ohne Zeile in `raw_processing` ist. Dann setzt `processor` in **einer** Transaktion:

1. den Endstatus (`complete` oder `incomplete`),
2. `runs.sd_imported_at` der betroffenen Messreihen (aus den Stand-Zeilen des Imports: `device_id`, `run_id`),
3. je Messreihe ein `run_events`-Ereignis mit `trigger = 'sd_import'`.

Erst danach startet die zweite Auswertung (`architecture.md` §4.5); sie sieht nie eine halb verarbeitete Datei.

---

## E. Rollen und Rechte

| Rolle | Rechte |
|---|---|
| `migrator` | unverändert; zusätzlich Neuaufbau (siehe F) und Pflege von `device_notes`, `run_notes` (F1) |
| `ingestor` (MQTT-Ingest und SD-Importer gemeinsam) | `INSERT` auf `raw_messages` und `imports`; sonst nur `SELECT`. **(angepasst durch ADR 0004)** Zusätzlich `INSERT` auf `ingest_events` |
| `processor` (neu) | alle bisherigen Schreibrechte von `ingestor` auf Daten- und Metatabellen (inkl. spaltenweisem `UPDATE` auf `boots`, `sessions`, `runs`); `INSERT` auf `raw_processing`; `UPDATE (status)` auf `imports`; `USAGE` auf die Sequenzen |
| `evaluator`, `grafana_ro` | unverändert |

| Entscheidung | Verworfen |
|---|---|
| Name `processor`, passend zu `migrator`, `ingestor`, `evaluator` | – |
| Gemeinsame Rolle für MQTT-Ingest und SD-Importer | getrennte Rollen: würden erzwingen, dass nur der Importer `imports` schreibt; eine Rolle mehr |

`processor` kommt in `bootstrap.sql` (Rollenliste), in `001_base.sql` (`USAGE` auf `public`, Default Privileges) und bekommt ein eigenes Passwort in `.env` sowie einen eigenen Dienst in `compose.yaml`.

---

## F. Neuaufbau

**Ablauf** als `migrator`, in einer Transaktion:

1. `raw_processing` und alle Tabellen leeren, die `processor` schreibt. `clock_corrections` wird im selben `TRUNCATE` mitgeleert, weil es per FK auf `boots` verweist (siehe F3).
2. `imports.status` von `complete`/`incomplete` auf `landed` zurücksetzen.

Danach verarbeitet `processor` alle Nachrichten neu, und `evaluator` kopiert die Zeitkorrekturen wieder (F3).

**(angepasst durch ADR 0009)** Befehl `uv run tools/dev.py rebuild-raw`: `processor` stoppen, `python -m pipeline.migrate.rebuild` als `migrator` (mit der Sperre des `processor`; Abbruch, solange er läuft), `processor` starten. Geleert wird mit `RESTART IDENTITY`, damit auch die `id`s von `run_events` und `device_status` gleich ausfallen. **Bekannte Lücke:** Wird eine Nachricht mit kleinerem `(ts_received, id)` live erst nach anderen committet (lange SD-Transaktion, Wiederholung des Ingestors nach einem DB-Ausfall), können Anker und `superseded` live anders ausfallen als im Neuaufbau ([ADR 0009](0009-processor.md), B2).

**Ziel:** Ein Neuaufbau ergibt dieselben Tabellen wie der Live-Betrieb, abgesehen von Änderungen am Code von `processor`. Dafür darf nichts in den Projektionen von der Uhr zur Verarbeitungszeit oder von Handarbeit abhängen.

**Nicht betroffen:** `annotations`, `run_tags` und `sessions` kommen per MQTT und stehen in `raw_messages`, sie entstehen neu. `ingest_events` sind Originaldaten des MQTT-Ingests wie `raw_messages` und werden nicht geleert (**angepasst durch ADR 0004**). Die Ergebnis-DB verweist über natürliche Schlüssel (`device_id`, `run_id`, `boot_id` vom Pico), die sich nicht ändern.

### F1. Handgepflegte Daten in eigenen Tabellen

`devices.hardware_rev`, `devices.notes` und `runs.notes` entfallen. Stattdessen:

| Tabelle | Spalten | Schlüssel |
|---|---|---|
| `device_notes` | `device_id`, `hardware_rev`, `notes` | PK `device_id` |
| `run_notes` | `device_id`, `run_id`, `notes` | PK `(device_id, run_id)` |

Beide ohne FK auf `devices` bzw. `runs`, damit sie den Neuaufbau überstehen. Nur `migrator` schreibt sie. Die Views `devices_current` und `runs_current` (G) joinen sie; verwaiste Einträge (z. B. vertippte `run_id`) zeigt `open_placeholders` wie verwaiste `run_tags`.

| Variante | Tradeoff |
|---|---|
| **Eigene Tabellen** ✅ | Die Tabellen von `processor` sind reine Projektionen, der Neuaufbau muss nichts beachten. Zwei Tabellen mehr; ohne FK sind verwaiste Notizen möglich. |
| Neuaufbau sichert und schreibt zurück | Schema bleibt. Mehr Logik im Neuaufbau, jede neue handgepflegte Spalte muss dort nachgetragen werden. |
| Über `annotations`/`run_tags` | Nutzt Vorhandenes. `hardware_rev` passt in keinen vorhandenen Typ; Geräte-Notizen per MQTT bräuchten eine Schemaänderung. |

### F2. Keine Handänderungen an Projektionen

Alles, was `processor` schreibt, folgt aus `raw_messages` und dem Code. Korrigiert wird über den Code und einen Neuaufbau, nicht per `UPDATE`. Der Auslöser `manual` in `run_events` entfällt.

| Variante | Tradeoff |
|---|---|
| **Keine Handänderungen** ✅ | Konsequent ELT, der Neuaufbau ist vollständig. Einzelfälle, die kein Code-Fehler sind (z. B. eine Messreihe fachlich verwerfen), gehen nur über Tags, Annotationen oder `run_notes`. |
| Tabelle mit Überschreibungen, die `processor` anwendet | Korrekturen überleben den Neuaufbau und sind dokumentiert. Eine zusätzliche Eingabe für `processor`. |
| Handänderungen erlaubt, gehen beim Neuaufbau verloren | Kein Aufwand. Eine stille Falle. |

### F3. `clock_corrections`: Abgleich durch `evaluator`

`clock_corrections` bleibt die Kopie der Korrekturen aus der Ergebnis-DB (ADR 0001, C3), mit FK auf `boots`. Beim Neuaufbau wird sie mitgeleert. `evaluator` gleicht **periodisch** ab: Korrekturen, die in der Ergebnis-DB stehen und in `clock_corrections` fehlen, kopiert er nach; Boots, die es (noch) nicht gibt, überspringt er und versucht sie beim nächsten Lauf erneut. So wächst die Kopie mit dem Neuaufbau mit, und auch andere Lücken (z. B. eine fehlgeschlagene Kopie) heilen von selbst. Neue Rechte braucht `evaluator` nicht.

| Variante | Tradeoff |
|---|---|
| **Wie bisher, beim Neuaufbau mitleeren, periodischer Abgleich** ✅ | Methodenvergleich bleibt in der Auswertung, FK bleibt, kein eigener Auslöser. Bis der Abgleich greift, zeigt Grafana keine korrigierte Zeit. Die Ausnahme von Prinzip 4 bleibt. |
| Befehl „alles neu kopieren“ am Ende des Neuaufbaus | Explizit. Braucht ein Kriterium für „`processor` fertig“; Lücken aus anderen Gründen bleiben unbemerkt. |
| FK streichen, Tabelle beim Neuaufbau nicht anfassen | Kein Sonderfall. Die DB garantiert den Bezug nicht mehr. |
| `processor` rechnet die Korrektur selbst (einfaches Betriebsverfahren oder allein) | Prinzip 4 ohne Ausnahme, Neuaufbau ohne Sonderfall. Methodenvergleich gehört in die Auswertung; `processor` müsste Abschnitte laufend neu berechnen und Zeilen ersetzen; ggf. zwei Implementierungen derselben Mathematik. |

### F4. Zeitstempel der Pipeline aus `ts_received`

`devices.first_seen`, `boots.created_at`, `runs.created_at` und `run_events.ts` setzt `processor` auf `raw_messages.ts_received` der Nachricht, die die Zeile bzw. das Ereignis ausgelöst hat, statt `DEFAULT now()`. Bei SD-Zeilen ist das der Import-Zeitpunkt; beim Ereignis `sd_import` ebenfalls. Die Bedeutung ist damit „wann die Pipeline das Auslösende empfangen hat“; sie ist beim Neuaufbau gleich. `raw_processing.processed_at` bleibt `now()`, weil es genau den Zeitpunkt der Verarbeitung zeigen soll.

Verworfen: `now()` beibehalten (nach einem Neuaufbau stünde überall dessen Zeitpunkt; Alter offener Platzhalter und Verlauf in `run_events` wären bedeutungslos).

---

## G. Ende einer Messreihe: `aborted` und `overdue` berechnet

`processor` speichert nur, was aus Nachrichten folgt: `runs.state` ist `running` oder `finished`, `end_reason` ist `duration`, `manual` oder `error`. Ob eine laufende Messreihe in Wahrheit schon zu Ende ist, ohne dass ihr Ende angekommen ist, berechnet die View `runs_current` in der Spalte `effective_state`. Es gibt keinen Timeout-Job, und `run_events` kennt den Auslöser `timeout` nicht mehr.

| `effective_state` | Bedingung | Bedeutung |
|---|---|---|
| `finished` | `state = 'finished'` | Ende empfangen |
| `aborted` | `running` und vom selben Pico gibt es einen neueren Boot (`boot_id` größer) oder eine neuere Messreihe (`run_id` größer), auch als Platzhalter | **sicher beendet**: Ein Neustart beendet eine Messreihe, und ein Pico hat immer nur eine laufende |
| `overdue` | `running`, kein Beleg, und `created_at + planned_duration_s + 20 min < now()` | **wahrscheinlich beendet**, Ende überfällig |
| `running` | sonst | |

Vorrang in dieser Reihenfolge. Kommt das Ende später doch noch an, zeigt die View sofort `finished`. Messreihen ohne geplante Dauer (unbegrenzt oder Platzhalter ohne Start) werden nie `overdue`, nur per Beleg `aborted`.

| Teilfrage | Gewählt | Verworfen |
|---|---|---|
| Speichern oder berechnen | berechnen: immer reproduzierbar, kein Timeout-Job in `processor` | speichern mit Uhrzeit (Neuaufbau erzeugt eine andere Historie); speichern mit Ereigniszeit (reproduzierbar, aber Rückfalllösung für stille Phasen und feste Verarbeitungsreihenfolge nötig) |
| Hinweise | Beleg, dazu Frist als Auffangnetz | nur Frist (übersieht den sicheren Fall, greift nie bei unbegrenzten Messreihen); zusätzlich Stille (kennzeichnet laufende Messreihen bei Netzausfall fälschlich) |
| Zustände | zwei: `aborted` (sicher) und `overdue` (Verdacht) | ein gemeinsamer Zustand `aborted` |
| Zeitbasis der Frist | `created_at` (Pipeline-Zeit, immer mit `now()` vergleichbar; bei Platzhaltern und reinen SD-Messreihen beginnt die Frist später) | `ts_start` (bei geschätzter Zeit evtl. um Tage verschoben); `ts_start` nur bei `synced` |
| Kulanzzeit | 20 min, fest in der View (ändern per Migration) | Einstellungstabelle; Grafana-Variable (Auswertung sähe einen anderen Wert) |

**Folgen:**
- Was live zwischenzeitlich `aborted` bzw. `overdue` angezeigt wurde, steht nicht in `run_events`; wann das Ende tatsächlich ankam, zeigt `raw_processing`.
- Die Auswertung erkennt „beendet“ über `runs_current`. Eine Messreihe, die erst `aborted`/`overdue` und später `finished` wird, wertet sie mit dem neuen Datenstand erneut aus. Wie sie den Datenstand feststellt, gehört zum Entwurf der Ergebnis-DB.
- Grafana alarmiert auf `effective_state`.

---

## Offene Punkte

- ~~**`processor`:** Bündelung, Reihenfolge, Erkennung von `conflict`, Indizes für die Suche nach der ersten Kopie~~: festgelegt in [ADR 0009](0009-processor.md) (A, B, C1), umgesetzt nach [`plan-processor.md`](../plan-processor.md).
- ~~**Weitere Konsistenzregeln** in `raw_processing`~~: CHECKs für Fehlerangaben und `duplicate_of` ([ADR 0009](0009-processor.md), C2); `duplicate_of_self` ist damit aus `processing_anomalies` entfallen.
- **Auswertung:** Wie sie den „aktuellen Datenstand“ einer Messreihe feststellt, damit ein Neuaufbau oder ein spätes Ende eine erneute Auswertung auslöst (Entwurf der Ergebnis-DB).
- **MQTT-Ingest:** Nebenläufigkeit, Bestätigung nach Commit, Broker-Konfiguration: festgelegt in [ADR 0006](0006-mqtt-ingest.md), Umsetzung nach [`plan-mqtt-ingest.md`](../plan-mqtt-ingest.md).
- ~~**SD-Importer:** Erkennung neuer Dateien (watchdog-Events oder Polling, wann ist eine Datei fertig kopiert), Reihenfolge von Archiv, DB-Transaktion und Löschen aus der Inbox~~: festgelegt in [ADR 0012](0012-sd-importer.md) (B, C) **(angepasst durch ADR 0012)**.
- **Namen** von Tabellen, Views, Spalten, Dienst und Paket (`raw_processing`, `device_notes`, `run_notes`, `processing_backlog`, `processing_anomalies`, `imports_summary`, `runs_current.effective_state`, Dienst `processor`, Paket `src/pipeline/processing/`) sind Vorschläge.
