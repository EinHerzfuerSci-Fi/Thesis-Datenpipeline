# ADR 0009: Verarbeitung (`processor`)

Stand: 2026-10-11
Status: angenommen und umgesetzt (2026-10-11)

Grundlage sind [ADR 0002](0002-rohdaten-db-spalten.md) (Spalten, Schlüssel, Zeit), [ADR 0003](0003-ingest-elt.md) (ELT, `raw_processing`, SD-Abschluss, Neuaufbau), [ADR 0004](0004-logging.md), [ADR 0005](0005-metriken.md) und [ADR 0006](0006-mqtt-ingest.md) (I7, I8, M2). Dieses Dokument hält fest, wie der `processor` gebaut ist, und schließt die offenen Punkte des `processor` aus ADR 0003. Die Entscheidungen fielen in Runden am 2026-10-06 und 2026-10-11; die Umsetzung folgt [`plan-processor.md`](../plan-processor.md), der dort mit den Nummern P1–P18 und O1–O9 arbeitet. Punkte in anderen Dokumenten, die sich dadurch ändern, sind dort mit **(angepasst durch ADR 0009)** markiert.

Die Nummer ist 0009, weil ADR 0008 das Backup-Konzept beschreibt.

## Überblick

| Bereich | Entscheidung |
|---|---|
| Bündelung | Batch (≤ 1000 Nachrichten) in einer Transaktion; Logik im Speicher; ein `COPY` je Tabelle; DB-Fehler → Halbieren bis zur Nachricht (A1) |
| Schreibweg | `COPY` direkt in die Zieltabelle, ohne `ON CONFLICT`; `ON CONFLICT DO NOTHING` nur für Platzhalter (A2) |
| Abholen | Sortierung `(ts_received, id)`; Fenster `now() − W` (W = 10 min) bei jeder Runde, voller Durchlauf beim Start, nach jedem Neuverbinden und stündlich; Polling 1 s (B1, B2) |
| Einzelinstanz | Session-Advisory-Lock; zweite Instanz wartet; Neuaufbau nimmt dieselbe Sperre (B3) |
| Duplikate | Vorab-Suche der ersten Kopie in `raw_processing` je Schlüsselform (partielle Indizes), Untergrenze `created_at − W`; Vergleich der geparsten Modelle (C1) |
| Konsistenz | CHECKs in `raw_processing` für Fehlerangaben und `duplicate_of` (C2) |
| Prüfungen im Mapping | `run` aus anderem Boot und falsche DS18B20-ROM → `error`/`mapping` (C3) |
| SD-Abschluss | `complete` = Ende in **dieser** Datei und letzte Zeile nicht abgeschnitten; eigener Schritt nach jeder Runde (D) |
| Neuaufbau | `uv run tools/dev.py rebuild-raw`: `processor` stoppen, `TRUNCATE … RESTART IDENTITY` als `migrator` mit Sperre, `processor` starten (E) |
| Metriken, Alarme | Batch-Metriken statt Dauer pro Nachricht; Verzug aus der Abholung; Alarm bei `error`/`conflict` (MQTT); Verzugs-Alarme schweigen während eines Neuaufbaus (F) |
| Tests | Fehlerinjektion in `picosim` mit erwarteten Ergebnissen je Nachricht als Orakel (G) |

---

## A. Bündelung und Schreibweg

### A1. Batch mit Halbieren

| Variante | Tradeoff |
|---|---|
| eine Transaktion pro Nachricht | Fehler von Natur aus isoliert. ~3–4 ms DB-CPU pro Nachricht (ADR 0006 M2), SD-Datei mit 86.000 Zeilen ~6 min, Neuaufbau eines Monats ~9 h |
| **Batch in einer Transaktion, Halbieren bei DB-Fehler** ✅ | ~0,5 ms pro Nachricht. Lehnt die DB den Batch ab, wird halbiert wie beim Ingestor; die erste Hälfte committet und landet im Cache, bevor die zweite läuft. Ein Codepfad: Ein Batch aus einer Nachricht ist der Einzelfall. Kostet ein Overlay für die Änderungen eines Batches |
| Batch mit Savepoint je Nachricht | Fehler isoliert, ein Commit pro Batch. Die Kosten pro Statement bleiben; kaum schneller als die erste Variante |

Die Nachricht, die die DB ablehnt, bekommt `error`/`db`; `error_code` ist der Name des Constraints, sonst der SQLSTATE. Scheitert auch ihre Stand-Zeile (Trigger meldet fehlendes Original, CHECK in `raw_processing`), ist das ein Bug: Der `processor` hält an (CRITICAL, `pipeline_processing_halted` = 1) und wartet auf SIGTERM.

### A2. Schreibweg ohne `ON CONFLICT`

| Variante | Tradeoff |
|---|---|
| temporäre Tabelle + `INSERT … ON CONFLICT DO NOTHING` (Messung M2) | Übersieht die Vorab-Suche eine erste Kopie, verwirft die DB die Zeile still; die Stand-Zeile behauptet `ok` ohne Zeile. Braucht `TEMP` |
| **`COPY` direkt in die Zieltabelle** ✅ | Eine Kollision ist ein Fehler, den das Halbieren findet (`error`/`db` mit Name des Unique-Keys): falsch eingeordnet (eigentlich `duplicate`), aber sichtbar; Behebung über Code und Neuaufbau. Ein Statement je Tabelle, kein `TEMP` |
| temporäre Tabelle + `RETURNING` und Nachsuche ohne Untergrenze | Richtige Einordnung auch bei Lücken der Vorab-Suche. Verdeckt Fehler in der Suche, mehr Code |

---

## B. Abholen und Reihenfolge

### B1. Fenster und Durchlauf

TimescaleDB kann das Lesen auf wenige Chunks begrenzen (Ausschluss zur Laufzeit mit `now()`, Ordered Append), den Anti-Join selbst aber nicht billiger machen. Chunk Skipping (nur für komprimierte Chunks), Continuous Aggregates (kein Anti-Join) und Jobs in der DB (Logik in PL/pgSQL statt mit `datenspec`) passen nicht.

| Variante | Tradeoff |
|---|---|
| Anti-Join über alles | Einfach, wächst mit der Tabelle |
| **kurzes Fenster je Runde, voller Durchlauf beim Start, nach Neuverbinden und stündlich** ✅ | Konstante Kosten; SD-Importe werden sofort gefunden, solange ihre Transaktion kürzer als W dauert. Der Durchlauf liest mit Cursor `(ts_received, id)` die Chunks einmal der Reihe nach |
| bewegliche Untergrenze | Etwas billiger im Leerlauf, mehr Zustand |
| Cursor + periodischer Abgleich | Am billigsten; jeder SD-Import käme zu spät (`ts_received` vom Beginn der Transaktion liegt hinter dem Cursor) |

Polling im Sekundentakt; war der Batch voll, folgt sofort der nächste. Verworfen: `LISTEN/NOTIFY` (ändert den Ingestor, Benachrichtigungen gehen verloren, zwei Mechanismen).

### B2. Bekannte Lücke der Reihenfolge

Live gilt die Reihenfolge, in der Zeilen sichtbar werden; ein Neuaufbau verarbeitet nach `(ts_received, id)`. Wird eine Zeile mit kleinerem Schlüssel erst später committet (SD-Import als lange Transaktion, Wiederholung des Ingestors nach einem DB-Ausfall), können der Anker eines Boots und der Gewinner bei `superseded` live anders ausfallen als im Neuaufbau. Das betrifft nur Boots bzw. Messreihen, die genau in diesem Zeitfenster zum ersten Mal und per SD *und* live auftauchen. Die Lücke wird hingenommen; Vorgabe für den SD-Importer: ein `ts_received` je Datei, gleich `imports.imported_at`.

### B3. Nur eine Instanz

| Variante | Tradeoff |
|---|---|
| **Session-Advisory-Lock, zweite Instanz wartet** ✅ | Von der DB erzwungen; eine versehentlich gestartete zweite Instanz wartet als Reserve (WARNING) und übernimmt nach dem Stopp der ersten. Nach jedem Neuverbinden: Sperre neu holen, Cache leeren, Durchlauf |
| zweite Instanz beendet sich | Wie beim Ingestor; Neustartschleife mit CRITICAL |
| nur über das Deployment | Nichts verhindert eine zweite Instanz oder einen vergessenen Stopp vor dem Neuaufbau; ein veralteter Cache erzeugte dann falsche `error`/`db`-Zeilen |

---

## C. Duplikate, Konsistenz, Prüfungen

### C1. Erste Kopie

Schlüssel: `(device_id, run_id, seq, source)` für `data`, `(device_id, boot_id, kind, seq, source)` für die übrigen Pico-Typen, `(kind, record_uuid)` für Laptop-Nachrichten; `status` hat keinen.

| Variante | Tradeoff |
|---|---|
| **Vorab-Suche in `raw_processing`** ✅ | Erkennt jede Kopie und jeden Konflikt, auch mit anderem `ts`/`up`. Je Schlüsselform eine Abfrage pro Batch über einen partiellen Index (nur `ok`/`superseded`); Untergrenze `created_at` des Boots bzw. der Messreihe minus W |
| nur `ON CONFLICT … RETURNING` der Datentabellen | Konflikte mit anderem `ts_device` landen doppelt (der Schlüssel der Hypertables enthält `ts_device`) |
| zusätzliche Indizes auf den Hypertables | Schließt die Lücke, Indizes auf den größten Tabellen |

Gleiche Modelle → `duplicate`, sonst `conflict`; unbekannte Schlüssel im Payload zählen nicht (der Vertrag ist das Modell). Eine zweite `info` bzw. ein zweiter Start oder ein zweites Ende **derselben Quelle mit anderer `seq`** ist `conflict` mit `duplicate_of` auf die füllende Nachricht; `superseded` bleibt der zweiten Quelle vorbehalten.

### C2. CHECKs in `raw_processing`

`(result = 'error')` genau dann, wenn `error_stage`, `error_code` und `error` gesetzt sind; `duplicate_of` genau bei `duplicate`/`conflict`; `duplicate_of <> raw_id`. Verworfen: nur Views (fehlerhafte Zeilen fallen erst später auf); zusätzlich Vollständigkeit des Schlüssels je Art (hängt am Schema, größeres Risiko, wegen eines Regelfehlers anzuhalten).

### C3. Prüfungen über das Schema hinaus

| Prüfung | Ergebnis | Begründung |
|---|---|---|
| `dev`, Art (`k`), `alarm_id` bzw. Ziel eines `cmd` im Topic passen zum Payload | `error`/`mapping` (`topic_dev`, `topic_kind`, `topic_alarm_id`, `topic_target`) | ADR 0003 C2 |
| Datensatz nennt `run` aus einem anderen Boot | `error`/`mapping` (`run_boot_mismatch`) | sonst zwei Zeitbasen in einer Messreihe und `aborted` trotz Daten; abgelehnt wird der später verarbeitete Datensatz, weil `runs.boot_id` fest ist |
| DS18B20-Schlüssel ≠ ROM aus `info` (nur bei bekannter ROM) | `error`/`mapping` (`ds18b20_rom_mismatch`) | ADR 0002; ohne Prüfung im `processor` prüft es niemand, weil der Schlüssel nicht gespeichert wird. Kostet den ganzen Messzyklus; dank ELT umkehrbar |
| `status` ≠ `online`/`offline` | `error`/`schema` (`status_value`) | |
| Laptop-Typ in einer SD-Datei | `error`/`mapping` (`laptop_kind_on_sd`) | |
| Ersatzzeile des Ingestors | `error`/`mapping` (`ingest_fallback`) | plan-mqtt-ingest.md 8.5 |

Eine Notiz zu einem unbekannten Pico legt ihn in `devices` an (`first_seen` = Empfang der Notiz). Füllt ein Start einen schon beendeten Platzhalter (Ende vor Start), entsteht `run_events` `finished → finished` mit Auslöser `run_start`.

---

## D. SD-Abschluss

| Teilfrage | Gewählt | Verworfen |
|---|---|---|
| `complete` | Ende-Datensatz **in dieser Datei** für jede Messreihe der Datei (eine `run`-Zeile mit `seq = seq_end`, auch `superseded`/`duplicate`) und letzte Zeile nicht abgeschnitten | Ende in der DB aus irgendeiner Quelle (sagt nichts über die Datei); zusätzlich alle `data`-Zeilen (Verschärfung über ADR 0003 D2 hinaus) |
| Zeitpunkt | eigener Schritt nach jeder Runde, die keinen vollen Batch hatte; eine Transaktion je Import | in der Transaktion der letzten Zeile (zweiter Weg für leere Dateien nötig) |
| `sd_imported_at` bei einem zweiten Import | überschreiben, jedes Mal ein `sd_import`-Ereignis | nur beim ersten Import |
| Fehler beim Abschluss | Import bleibt `landed`, ERROR einmal je Import und Prozesslauf, neuer Versuch in der nächsten Runde | 5 Versuche, dann Ende (blockiert die ganze Verarbeitung) |

---

## E. Neuaufbau

`uv run tools/dev.py rebuild-raw` (Rückfrage, `--yes`): `processor` stoppen → `python -m pipeline.migrate.rebuild` im Container `migrate` als `migrator` → `processor` starten. Der Neuaufbau holt `PROCESSOR_LOCK_ID` per `pg_try_advisory_lock` und bricht ab, solange ein `processor` sie hält. In einer Transaktion: `TRUNCATE … RESTART IDENTITY` über alle Tabellen mit Schreibrecht für `processor` und `clock_corrections`, `imports.status` zurück auf `landed`. `RESTART IDENTITY` macht auch die `id`s von `run_events` und `device_status` gleich; ein Integrationstest zeigt, dass ein Neuaufbau zeilengenau dieselben Tabellen ergibt.

Verworfen: Befehl ohne Stoppen (ein Handgriff mehr); Neuaufbau durch den `processor` selbst über eine `SECURITY DEFINER`-Funktion (die Rolle des Normalbetriebs könnte alle Projektionen leeren).

---

## F. Metriken und Alarme

| Teilfrage | Gewählt | Verworfen |
|---|---|---|
| Dauer | `pipeline_processing_batch_duration_seconds` und `pipeline_processing_batch_messages`; `pipeline_processing_duration_seconds{kind}` entfällt | Batchdauer ÷ Anzahl je Nachricht beobachten (verfälscht Zählungen) |
| Verzugs-Gauges | aus der eigenen Abholung (Aggregat je Quelle über das Fenster bzw. beim Durchlauf); Alter per `set_function` erst beim Abruf berechnet, damit es weiter wächst, wenn der `processor` hängt | eigene Abfrage auf `processing_backlog` (liest jedes Mal alles) |
| Alarm auf Fehler | `increase(pipeline_processing_messages_total{result=~"error\|conflict", source="mqtt"}[5m]) > 0` | kein Alarm; auch SD (abgeschnittene letzte Zeilen und Neuaufbau lösen aus) |
| Neuaufbau | `pipeline_processing_rebuild_active` = 1, solange der Durchlauf läuft, der mit leerer `raw_processing` begann; die vier Verzugs-Regeln und der Fehler-Alarm schweigen so lange (SQL-Regeln über einen Ausdruck `$A * (1 - $B)` mit `B` = `max(pipeline_processing_rebuild_active) or vector(0)`); neue Regel „Neuaufbau ohne Fortschritt“ | hinnehmen; Stummschaltung per Grafana-API mit fester Dauer; Marke in einer eigenen Tabelle (übersteht Neustarts, mehr Aufwand) |

Startet der `processor` während eines Neuaufbaus neu, ist `raw_processing` nicht mehr leer; danach greifen die Alarme wieder (hingenommen). Während des Neuaufbaus verarbeitet er auch Live-Nachrichten erst, wenn der Durchlauf sie erreicht; Grafana zeigt so lange keine neuen Daten.

---

## G. Testdaten

| Variante | Tradeoff |
|---|---|
| Fälle von Hand in den Tests | Klein und gezielt, nicht realistisch |
| **erst `picosim` um Fehlerinjektion erweitern** ✅ | Jede Störung (Verlust, Kopie, Konflikt, kaputtes JSON, falsches Topic, Abbruch mit Puffer, Firmware-Fehler) mit erwartetem `result`/`error_stage`/`error_code` je Nachricht im Manifest. Dient als Orakel vom Parser bis zum Ende-zu-Ende-Test über Broker und Ingestor. SD-Fälle bleiben Handarbeit, bis die Firmware das Dateiformat festlegt |

---

## Folgen

- Der `processor` schreibt als einziger Dienst die Daten- und Metatabellen; ein Neuaufbau mit demselben Code ergibt dieselben Tabellen (bis auf die Lücke B2).
- Live kommt zum Verzug des Ingestors (~1 s) höchstens ~1 s hinzu. Gemessen (2026-10-11, `soak_1h`, 105.220 Nachrichten, Mac mit OrbStack): Rückstau und Neuaufbau mit ~3.700 Nachrichten/s, ~119 µs CPU des `processor` pro Nachricht; Fenster 15 ms, `processing_backlog` 24 ms ([Plan, Abschnitt 16](../plan-processor.md#16-messung-schritt-13)).
- Unter den Broker-ACLs (ADR 0007) kann ein Pico kein unbekanntes Topic senden; `ignored` entsteht im Betrieb also nur über Fehlkonfiguration bzw. bei `MQTT_AUTH=off`.

## Offene Punkte

- Verzugs-Schwellen (ADR 0005): MQTT 2 min passt zu den Messwerten; SD 30 min ist großzügig (eine Datei mit 86.000 Zeilen ist nach ~25 s verarbeitet). Startwerte vorerst unverändert; Senken auf z. B. 10 min offen.
- Ob die SQL-Alarme auf `processing_backlog` bei großen Datenmengen zu teuer werden (lesen jede Minute alles).
- SD-Importer: Vorgabe `imported_at` = `ts_received` aller Zeilen einer Datei umsetzen.
