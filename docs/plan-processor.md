# Plan: Verarbeitung (`processor`)

Stand: 2026-10-06
Status: alle Fragen entschieden (2026-10-06), siehe [Abschnitt 2](#2-entscheidungen-2026-10-06) und [Abschnitt 13](#13-offene-fragen); alle Schritte (1–13) umgesetzt
Basis: [ADR 0002](adr/0002-rohdaten-db-spalten.md) (Spalten, Schlüssel, Zeit), [ADR 0003](adr/0003-ingest-elt.md) (ELT, `raw_processing`, SD-Abschluss, Neuaufbau), [ADR 0004](adr/0004-logging.md) (A2, D2), [ADR 0005](adr/0005-metriken.md) (A4, B4, C2), [ADR 0006](adr/0006-mqtt-ingest.md) (I7, I8, M2), [`plan-mqtt-ingest.md`](plan-mqtt-ingest.md) (8.5), [`plan-simulator.md`](plan-simulator.md) (Schritt 3), `datenspec` v0.3.0

## 1. Ziel

Der `processor` (`src/pipeline/processing/`, Dienst `processor`, Rolle `processor`) liest jede Nachricht aus `raw_messages`, die noch keine Zeile in `raw_processing` hat, und schreibt daraus die Daten- und Metatabellen. Für jede Nachricht legt er in derselben Transaktion ihre Stand-Zeile an. Er ist der einzige Schreiber dieser Tabellen; ein Neuaufbau mit demselben Code ergibt dieselben Tabellen wie der Live-Betrieb (bis auf die Lücke in 4.4).

| Anforderung | Quelle |
|---|---|
| jede Nachricht genau eine Stand-Zeile mit `result`, ggf. `error_stage`/`error_code`/`error`, Schlüssel, `duplicate_of` | ADR 0003 B, C |
| Validierung mit `datenspec`, Modelle unverändert | ADR 0006 I7 |
| Platzhalter für `devices`, `boots`, `runs`, `sessions`; Anker pro Boot, nie geändert | ADR 0002, ADR 0003 F4, ADR 0006 I8 |
| Pipeline-Zeitstempel aus `ts_received` | ADR 0003 F4 |
| `runs.state` nur `running`/`finished`, `run_events` für Start, Ende, SD-Import | ADR 0002, ADR 0003 G |
| fehlerhafte Nachrichten halten nicht an; Bugs → `error` + ERROR mit Stacktrace; Trigger-Fehler → anhalten | ADR 0003 B5, ADR 0004 A2 |
| SD-Importe abschließen | ADR 0003 D3 |
| mehrzeilige Statements statt eines pro Zeile | ADR 0006 M2 |
| Metriken B4, Logging D2, geordnetes Beenden | ADR 0005, ADR 0004 |

Erwartetes Ergebnis (Schätzung nach ADR 0006 M2, nachgemessen in Schritt 13): ~0,5 ms DB-CPU pro Nachricht, also ≥ ~1.500 Nachrichten/s im Rückstau; eine SD-Datei mit 86.000 Zeilen in unter einer Minute; Neuaufbau eines Monats bei 3 Nachrichten/s (~8 Mio.) in ~1–2 h; live höchstens ~1 s Verzug zusätzlich zum Ingestor.

**Nicht Teil dieses Plans:** SD-Importer (Tests legen `imports` und SD-Zeilen selbst an), Auswertung, Ergebnis-DB, `clock_corrections` (schreibt `evaluator`).

## 2. Entscheidungen (2026-10-06)

Kurzfassung der Runden; die Nummern verwendet der Rest des Plans.

| # | Frage | Entscheidung |
|---|---|---|
| P1 | Bündelung | Batch (≤ 1000 Nachrichten) in **einer** Transaktion; Logik im Speicher, dann ein mehrzeiliges Statement pro Tabelle (`COPY` direkt in die Zieltabelle, ohne `ON CONFLICT`, O1); seltene Metadaten-Änderungen als Einzel-Statements in derselben Transaktion. DB lehnt den Batch ab → Rollback, Halbieren wie beim Ingestor, bis die Nachricht gefunden ist; sie bekommt `error`/`db`. Ein Codepfad (ein Batch aus einer Nachricht ist der Einzelfall) |
| P2 | Reihenfolge und Abholen | Sortierung `(ts_received, id)`. Jede Runde: Anti-Join nur über ein kurzes Fenster (`ts_received ≥ now() − W`, W ≈ 10 min, Chunk-Ausschluss von TimescaleDB). Voller Durchlauf beim Start, nach jedem Neuverbinden und periodisch (stündlich). Commit-Rennen werden dokumentiert (4.4) |
| P3 | Abholauslöser | Polling im Sekundentakt; war der Batch voll, sofort weiter |
| P4 | Verzugs-Gauges | aus der eigenen Abholung (8.1); Alter per `Gauge.set_function` erst beim Abruf berechnet |
| P5 | Batchgröße | 1000 |
| P6 | Einzelinstanz | Session-Advisory-Lock; eine zweite Instanz wartet (WARNING). Nach jedem Neuverbinden Sperre neu holen und Cache leeren. Der Neuaufbau nimmt dieselbe Sperre |
| P7 | `duplicate`/`conflict` | Vorab-Suche der ersten Kopie in `raw_processing`, eine Abfrage pro Batch über partielle Indizes je Schlüsselform (nur `ok`/`superseded`), Untergrenze `created_at` des Boots bzw. der Messreihe − W; Vergleich der geparsten Modelle |
| P8 | CHECKs in `raw_processing` | `(result = 'error') = (error_stage IS NOT NULL)` samt `error_code`/`error`; `(duplicate_of IS NOT NULL) = (result IN ('duplicate','conflict'))`; `duplicate_of <> raw_id` |
| P9 | `complete` | Ende-Datensatz **in dieser Datei** für jede Messreihe der Datei (eine `run`-Zeile des Imports mit `seq = runs.seq_end`, auch wenn sie `superseded` ist) und letzte Zeile nicht abgeschnitten |
| P10 | Zeitpunkt des SD-Abschlusses | eigener Schritt nach jeder Abholrunde, eigene Transaktion je Import. Vorgabe für den SD-Importer: `imported_at` = `ts_received` aller Zeilen der Datei |
| P11 | Notiz zu unbekanntem Pico | legt `devices` an (`first_seen` = Empfang der Notiz) |
| P12 | Prüfungen im Mapping | Datensatz nennt `run` aus einem anderen Boot → `error`/`mapping`; DS18B20-Schlüssel ≠ `boots.ds18b20_rom` → `error`/`mapping` (nur bei bekannter ROM) |
| P13 | ohne eigene Frage übernommen | Topic `unknown` → `ignored`; `status` ≠ `online`/`offline` → `error`/`schema`; Laptop-Typ auf SD → `error`/`mapping`; Ersatzzeile → `error`/`mapping` mit Grund aus `decode_note` |
| P14 | Start füllt beendeten Platzhalter | `run_events` `finished → finished`, Auslöser `run_start` |
| P15 | Neuaufbau | `uv run tools/dev.py rebuild-raw` (Rückfrage, `--yes`): `processor` stoppen → Neuaufbau als `migrator` mit Try-Lock → `processor` starten; `TRUNCATE … RESTART IDENTITY` |
| P16 | Testdaten | erst `picosim` um `faults.py` erweitern (Simulator-Plan Schritt 3), Umfang: alle MQTT-Störungen aus dessen §6 plus die Fälle aus P11–P14; SD-Fälle mit Buildern in den Tests |
| P17 | Alarm auf Fehler-Ergebnisse | `increase(pipeline_processing_messages_total{result=~"error\|conflict", source="mqtt"}[5m]) > 0` |
| P18 | Ablage von `faults.py` | im Simulator-Plan; dieser Plan setzt ihn voraus |

## 3. Modulschnitt (Vorschlag)

Der Kern ist eine reine Funktion über eine Liste von `raw_messages`-Zeilen und einen Zustand; DB-Zugriffe liegen außen herum. So lässt sich die Fachlogik mit `picosim` (`MemoryBus`) ohne DB testen (`plan-simulator.md` 8.3).

### 3.1 `src/pipeline/processing/`

Der Paketname steht schon in `compose.yaml` (`python -m pipeline.processing`).

| Datei | Inhalt |
|---|---|
| `__main__.py` | `setup_logging()`, Settings (`NetworkSettings`, `RawDbSettings`), Startmeldung mit Version, `start_metrics_server()`, `ProcessorService(...).run()`; Exit 0 bei geordnetem Stopp |
| `rows.py` | `RawRow` (Spalten von `raw_messages` mit `id`), `Outcome` (eine Stand-Zeile: `result`, `error_stage`, `error_code`, `error`, Schlüssel, `duplicate_of`) |
| `parse.py` | Stufen `json` und `schema` sowie die Prüfungen von Topic ↔ Payload (Stufe `mapping`, 5.1): `parse(row) -> Parsed \| Outcome`. `Parsed` trägt Modell, `kind`, Schlüssel, Topic-Infos |
| `keys.py` | Schlüssel je Art (`DataKey`, `BootScopedKey`, `UuidKey`), Bereich (Boot bzw. Messreihe) für die Untergrenze aus P7 |
| `state.py` | Cache (ADR 0006 I8): bekannte Geräte, Boots (`ts_anchor`, `created_at`, Platzhalter, `ds18b20_rom`, wer `info` gefüllt hat), Messreihen (`boot_id`, `created_at`, Platzhalter, Start/Ende gefüllt, `state`), Sessions; Laden fehlender Einträge pro Batch (eine Abfrage je Tabelle); `Overlay` für die Änderungen eines Batches, übernommen erst nach dem Commit |
| `mapping/` | je Art eine Funktion `Parsed × Overlay → Effects \| Outcome` (`data.py`, `tele.py`, `events.py` für `alert`/`err`/`log`/`ack`, `info.py`, `run.py`, `status.py`, `laptop.py`); `Effects` sind Zeilen für die Datentabellen, Änderungen an Metadaten, `run_events` und das `Outcome` |
| `timebase.py` | `ts_device`, `ts_device_reported`, `ts_quality`, `uptime_ms` aus `ts`, `up` und Anker |
| `dedup.py` | Kopien innerhalb des Batches; Abfrage der ersten Kopien (P7), Laden und Parsen ihrer Payloads, Vergleich |
| `core.py` | Kern eines Batches ohne DB: parsen → Kopien erkennen → der Reihe nach abbilden; liefert Stand-Zeilen und `Overlay` (ergänzt in Schritt 5) |
| `batch.py` | ein Batch mit DB: Cache füllen → `core` → schreiben; Halbieren bei DB-Fehler (6.2) |
| `writes.py` | Schreiben eines Batches in einer Transaktion (Reihenfolge 5.4): Metadaten, `run_events`, Datentabellen per `COPY`, `raw_processing` per `COPY` |
| `queries.py` | Lesen für einen Batch: fehlende Einträge des Caches, erste Kopien in `raw_processing` je Schlüsselform, füllende Nachricht für O5 (ergänzt in Schritt 6) |
| `fetch.py` | Abholabfragen (Fenster, Durchlauf), Aggregat für die Gauges |
| `imports.py` | SD-Abschluss (7) |
| `lock.py` | Advisory-Lock holen, warten, prüfen |
| `metrics.py` | Metriken aus ADR 0005 B4 (8.1) |
| `service.py` | `ProcessorService`: Verbindung, Sperre, Hauptschleife (4.1), Durchläufe, Abschluss der Importe, Fehlerklassen (6), Anhalten, Beenden |

### 3.2 Außerhalb des Pakets

| Datei | Inhalt |
|---|---|
| `src/pipeline/common/config/pipeline.py` | Konstanten aus Abschnitt 10 |
| `src/pipeline/migrate/rebuild.py` | Neuaufbau als `migrator` (9), Aufruf `python -m pipeline.migrate.rebuild` (eigenes Modul, damit `python -m pipeline.migrate raw` unverändert bleibt) |
| `tools/dev.py` | Befehl `rebuild-raw` |
| `db/raw/migrations/003_hypertables.sql` | CHECKs und Indizes für `raw_processing` (11) |
| `infra/grafana/provisioning/alerting/pipeline.yaml` | Alarm P17 |
| `simulator/` | `faults.py` und Szenarien nach `plan-simulator.md` Schritt 3 |

## 4. Ablauf

### 4.1 Hauptschleife

1. **Start:** Logging, Metrik-Server, DB verbinden (Backoff mit `DbOutage` wie beim Ingestor), Sperre holen (`pg_try_advisory_lock(PROCESSOR_LOCK_ID)`; belegt → einmal WARNING „wartet auf Sperre“, alle `PROCESSING_LOCK_RETRY_S` erneut), Cache leeren, Modus **Durchlauf**. Ist `raw_processing` beim Start leer (nach einem Neuaufbau oder bei frischer DB), ist es ein **Neuaufbau-Durchlauf**: `pipeline_processing_rebuild_active` = 1 bis zu seinem Ende (O9).
2. **Runde:** einen Batch abholen (4.2), verarbeiten (5), committen. War der Batch voll, sofort die nächste Runde; sonst SD-Abschluss (7), Gauges aktualisieren, `PROCESSING_POLL_S` warten.
3. **Durchlauf:** wie die Runde, aber ohne Fensterbegrenzung und mit Cursor (4.2). Endet, sobald ein Batch nicht voll ist; danach Modus **Fenster**. Ausgelöst beim Start, nach jedem Neuverbinden und alle `PROCESSING_SWEEP_INTERVAL_S`.
4. **Stopp (SIGTERM/SIGINT):** laufenden Batch zu Ende führen und committen, keinen neuen beginnen, Verbindung schließen (gibt die Sperre frei), Exit 0. Dauert der Batch länger als `PROCESSING_STOP_TIMEOUT_S` nach dem Signal, Verbindung schließen ohne Commit; es geht nichts verloren, der Batch wird beim nächsten Start wiederholt.

### 4.2 Abholen

Fenster (jede Runde):

```sql
SELECT m.id, m.ts_received, m.source, m.topic, m.device_id, m.import_id, m.line_no,
       m.mqtt_dup, m.mqtt_retained, m.payload, m.decode_note
FROM raw_messages m
WHERE m.ts_received >= now() - %(window)s
  AND NOT EXISTS (SELECT 1 FROM raw_processing p
                  WHERE p.raw_id = m.id AND p.ts_received = m.ts_received)
ORDER BY m.ts_received, m.id
LIMIT %(max_batch)s
```

Durchlauf: dieselbe Abfrage ohne Fensterbedingung, dafür `(m.ts_received, m.id) > (%(after_ts)s, %(after_id)s)` mit dem letzten Datensatz des vorigen Batches als Cursor. Ordered Append liest die Chunks ab dem Cursor der Reihe nach und hört nach `LIMIT` auf; ein Durchlauf liest `raw_messages` damit einmal ganz, nicht einmal pro Batch.

Was der Durchlauf hinter dem Cursor verpasst (eine Zeile, die während des Durchlaufs mit kleinerem `ts_received` committet wird), findet das Fenster oder der nächste Durchlauf.

### 4.3 Woher spät committete Zeilen kommen

| Ursache | gefunden durch |
|---|---|
| SD-Import: lange Transaktion, `ts_received` vom Beginn | Fenster, solange die Transaktion kürzer als W dauert; sonst Durchlauf |
| Ingestor wiederholt nach einem DB-Ausfall einen Batch mit altem `ts_received` | Durchlauf nach dem Neuverbinden (der `processor` hat die DB ebenfalls verloren); sonst periodischer Durchlauf |
| Ingestor: Batches nacheinander, `ts_received` steigt | trifft nicht zu |

### 4.4 Reihenfolge und bekannte Lücke

Innerhalb eines Batches werden die Nachrichten in Sortierreihenfolge abgebildet; der Zustand eines Boots oder einer Messreihe hängt damit nur von dieser Reihenfolge ab. Ein Neuaufbau verarbeitet alles im Durchlauf in Sortierreihenfolge und ist in sich reproduzierbar.

**Lücke:** Live gilt die Reihenfolge, in der Zeilen sichtbar werden. Wird eine Zeile mit kleinerem `(ts_received, id)` erst nach anderen committet (4.3), verarbeitet sie der Live-Betrieb später als der Neuaufbau. Davon hängen nur ab: der Anker eines Boots (die erste verarbeitete Nachricht) und der Gewinner bei `superseded`. Betroffen ist das nur, wenn ein Boot bzw. eine Messreihe zum ersten Mal genau in diesem Zeitfenster und per SD *und* live auftaucht. Die Lücke wird in ADR 0003 F dokumentiert, nicht geschlossen.

## 5. Verarbeitung eines Batches

### 5.1 Stufen je Nachricht

| Stufe | Prüfung | Ergebnis bei Fehler |
|---|---|---|
| Vorprüfung | `decode_note` beginnt mit `Ersatzzeile:` | `error`/`mapping`, `error_code` = `ingest_fallback`, `error` = `decode_note` |
| Topic | MQTT: `classify(topic)`; `unknown` | `ignored` |
| `status` | Payload ist `online` oder `offline` | `error`/`schema`, `error_code` = `status_value` |
| `json` | `validate_json` meldet `json_invalid` (auch abgeschnittene letzte SD-Zeile) | `error`/`json`, `error_code` = Pydantic-Fehlertyp |
| `schema` | `record_adapter.validate_json` (Absender Pico oder SD) bzw. `laptop_adapter.validate_json` (Absender Laptop); `v` außerhalb, `k` fehlt, Felder | `error`/`schema`, `error_code` = Typ des ersten Pydantic-Fehlers, `error` = gekürzte Meldung |
| `mapping` (Topic ↔ Payload) | `k` passt zur Art des Topics; `dev` im Topic = `dev` im Payload; `alarm_id` im Topic = `id` im Payload; Ziel eines `cmd` im Topic ist eine gültige `device_id` (ergänzt bei der Umsetzung) | `error`/`mapping` (`topic_kind`, `topic_dev`, `topic_alarm_id`, `topic_target`) |
| `mapping` (SD) | SD-Zeile mit Laptop-Typ: erkannt, wenn `record_adapter` scheitert und `k` im JSON ein Laptop-Typ ist | `error`/`mapping`, `error_code` = `laptop_kind_on_sd` |
| `mapping` (Fachlogik) | P12 und die Prüfungen je Art (5.3) | `error`/`mapping` |
| `db` | `CHECK`, FK, Unique beim Schreiben (6.2) | `error`/`db`, `error_code` = Constraint-Name, sonst SQLSTATE |

Bleibt es bei `validate_json` (ADR 0006 I7), braucht `k` vorab kein eigenes `json.loads`; nur im Fehlerpfad wird für die SD-Prüfung einmal dekodiert.

Eine Nachricht mit `error` hinterlässt **nur** ihre Stand-Zeile: Alles, was die Abbildung im `Overlay` angelegt hätte (Gerät, Platzhalter), wird verworfen.

Die Modelle von `datenspec` ignorieren unbekannte Schlüssel (`extra = "ignore"`). Zwei Payloads, die sich nur darin unterscheiden, sind beim Vergleich gleich und ergeben `duplicate` (O8).

### 5.2 Gemeinsam für Pico-Datensätze

1. **Gerät:** unbekannt → `devices (device_id, first_seen = ts_received)`.
2. **Boot:** unbekannt → Platzhalter `boots` mit `created_at = ts_received`, `ts_anchor = ts_received − up`. Bei `info` als erster Nachricht des Boots entsteht die Zeile gleich vollständig (5.3). Der Anker wird nie geändert.
3. **Zeit:** `ts` gesetzt → `ts_device = ts_device_reported = ts`, `synced`; sonst `ts_device = ts_anchor + up`, `estimated`; `uptime_ms = round(up · 1000)`.
4. **Messreihe** (wenn `run` gesetzt): unbekannt → Platzhalter `runs` mit `boot_id = boot`, `created_at = ts_received`, `state = running`, ohne Ereignis (ADR 0002). Bekannt mit anderem `boot_id` → `error`/`mapping`, `error_code` = `run_boot_mismatch` (P12). `runs.boot_id` lässt sich nicht ändern; abgelehnt wird also der später verarbeitete Datensatz.
5. **Duplikat** (5.5): erste Kopie aus derselben `source` vorhanden → `duplicate` bzw. `conflict`, keine weiteren Zeilen.

### 5.3 Je Nachrichtentyp

| Art | Schreibt | Prüfungen und Sonderfälle | `result` |
|---|---|---|---|
| `data` | `measurements`, je Eintrag in `m.tcs3448` eine Zeile `tcs_captures` (`capture_idx` = Position) | DS18B20-Schlüssel ≠ `boots.ds18b20_rom` bei nicht leerer ROM → `error`/`mapping` (`ds18b20_rom_mismatch`, P12); Platzhalter-Boot → nicht geprüft, später nicht nachgeprüft | `ok` |
| `tele` | `telemetry` | – | `ok` |
| `alert`, `err`, `log` | `alerts`, `errors`, `logs` | `alert`: `alarm_id` siehe 5.1 | `ok` |
| `ack` | `command_acks` | zweites Ack mit neuer `seq` zum selben `cmd_id` verletzt `UNIQUE (cmd_id, device_id, source)` → über das Halbieren `error`/`db` | `ok` |
| `info` | `boots`: unbekannt → vollständige Zeile (`is_placeholder = false`, Anker aus dieser Nachricht); Platzhalter → `UPDATE` aller `info`-Spalten, `is_placeholder = false` | Boot schon aus der anderen Quelle gefüllt → keine Änderung, `superseded`; aus derselben Quelle mit anderer `seq` → `conflict` (O5) | `ok`, `superseded` bzw. `conflict` |
| `run` (`ev = start`) | `runs`: unbekannt → neue Zeile `running` + Ereignis `NULL → running`; Platzhalter → Start-Felder, `session_id`, `is_placeholder = false` + Ereignis `running → running` bzw. `finished → finished` (P14); je Schritt in `cfg.capture.captures` eine Zeile `run_captures` (seit v0.6.0) | Session unbekannt → Platzhalter `sessions`; Start schon gefüllt → keine Änderung: andere Quelle `superseded`, dieselbe Quelle mit anderer `seq` `conflict` (O5) | `ok`, `superseded` bzw. `conflict` |
| `run` (`ev = end`) | `runs`: unbekannt → Platzhalter mit Ende-Feldern, `state = finished` + Ereignis `running → finished`; `running` → Ende-Felder, `finished` + Ereignis `running → finished` | schon `finished` → keine Änderung: andere Quelle `superseded`, dieselbe Quelle mit anderer `seq` `conflict` (O5); Ende vor Start verletzt `runs_end_after_start` bzw. `runs_seq_end_after_start` → `error`/`db` | `ok`, `superseded` bzw. `conflict` |
| `status` | `devices` (falls neu), `device_status (status, ts_received, mqtt_retained)` | kein Schlüssel, keine Duplikaterkennung | `ok` |
| `cmd` | `commands`; `target_device_id` aus dem Topic (`thesis/all/cmd` → `NULL`), `ts_sent = ts` | Session unbekannt → Platzhalter | `ok` |
| `session` | `sessions`: unbekannt → neu; Platzhalter → `UPDATE` (Titel, Art, `created_at = ts`, `ts_received`), `is_placeholder = false` | – | `ok` |
| `annotation` | `annotations`; Gerät unbekannt → `devices` (P11); Session unbekannt → Platzhalter | `run` ohne FK | `ok` |
| `tag` | `run_tags` | kein FK, kein Gerät angelegt | `ok` |

`run_events.ts` und `source` kommen von der auslösenden Nachricht, `detail` ist `cmd_id` (falls gesetzt). `superseded` gilt laut ADR 0003 C1 für die zweite **Quelle**. Eine zweite `info`- bzw. Start-/Ende-Nachricht derselben Quelle mit anderer `seq` (laut Spec nicht vorgesehen) ist `conflict` (O5): `duplicate_of` zeigt auf die füllende Nachricht derselben Quelle, gesucht über den Index `raw_processing_first_boot` mit `(device_id, boot_id, kind)`.

### 5.4 Schreiben

Reihenfolge in der Transaktion (wegen der Fremdschlüssel): `devices` → `sessions` → `boots` → `runs` → `run_events` → Datentabellen → `raw_processing`.

- **Metadaten:** Der Batch rechnet je Zeile den Endzustand aus und schreibt ihn einmal: neue Zeilen per `INSERT … ON CONFLICT DO NOTHING` (I8; nach einem Neustart treffen sie vorhandene Zeilen), geänderte per `UPDATE` der freigegebenen Spalten. Zwischenstände (Platzhalter, im selben Batch gefüllt) erreichen die DB nicht; geprüft wird nur der Endzustand.
- **Datentabellen** und **`raw_processing`:** je Tabelle ein `COPY` direkt in die Zieltabelle, ohne `ON CONFLICT` (O1). Übersieht die Vorab-Suche (P7) eine erste Kopie, verletzt die Zeile den Unique-Key; das Halbieren findet die Nachricht, sie bekommt `error`/`db` mit dem Namen des Keys. Die Einordnung ist dann falsch (eigentlich `duplicate`), aber sichtbar; Behebung über Code und Neuaufbau. `ON CONFLICT DO NOTHING` gibt es nur bei den Platzhaltern (I8).
- **Rechte:** alle Statements sind durch `006_grants.sql` abgedeckt (`INSERT`, spaltenweises `UPDATE`). Temporäre Tabellen und das Recht `TEMP` sind nicht nötig.

### 5.5 Duplikate und Konflikte

| Art | Schlüssel | Bereich für die Untergrenze |
|---|---|---|
| `data` | `(device_id, run_id, seq, source)` | Messreihe |
| übrige Pico-Typen außer `status` | `(device_id, boot_id, kind, seq, source)` | Boot |
| `cmd`, `session`, `annotation`, `tag` | `(kind, record_uuid)` (immer `mqtt`) | keiner |

1. **Im Batch:** Ein Schlüssel, der im Batch schon vorkam, wird gegen die frühere Nachricht verglichen; `duplicate_of` ist deren `raw_id`.
2. **In der DB:** eine Abfrage pro Batch für alle übrigen Schlüssel (`unnest` der Schlüssel, Join auf `raw_processing` mit `result IN ('ok','superseded')`). Untergrenze `p.ts_received >= created_at − W` aus dem Cache, damit TimescaleDB alte Chunks ausschließt; Laptop-Schlüssel ohne Untergrenze.
3. **Vergleich:** Payload der ersten Kopie laden (`raw_messages` über `(id, ts_received)`), mit demselben Adapter parsen, Modelle vergleichen: gleich → `duplicate`, sonst `conflict`; `duplicate_of` = `raw_id` der ersten Kopie.
4. Eine erste Kopie mit `error` zählt nicht; eine identische zweite Nachricht scheitert dann genauso.

Partielle Indizes (11): je Schlüsselform einer, nur über erste Kopien.

### 5.6 Stand-Zeile

| Spalte | Wert |
|---|---|
| `raw_id`, `ts_received`, `source`, `device_id` | aus `raw_messages`; `device_id` bei Laptop-Nachrichten aus dem Payload (`dev` von `annotation`/`tag`), bei `cmd` das Ziel aus dem Topic |
| `processor_version` | `pipeline_version()` |
| `kind`, `schema_version` | soweit gelesen; `status` ohne `schema_version` |
| `boot_id`, `run_id`, `seq`, `record_uuid` | Schlüssel, soweit gelesen |
| `processed_at` | `DEFAULT now()` |

## 6. Fehlerbehandlung

### 6.1 Einordnung

| Fall | Verhalten | Log (ADR 0004) |
|---|---|---|
| deterministischer Fehler einer Nachricht (5.1) | Stand-Zeile mit `error` | keines (A1) |
| unerwartete Ausnahme im eigenen Code beim Parsen oder Abbilden | `error`, `error_stage` = Stufe, `error_code` = voll qualifizierte Klasse, `error` = Meldung; Batch läuft weiter | ERROR mit Stacktrace, `raw_id` (A2) |
| `psycopg.DataError`, `IntegrityError` beim Schreiben | Halbieren (6.2) | keines pro Nachricht |
| Stand-Zeile einer einzelnen Nachricht lässt sich nicht schreiben (Trigger meldet fehlendes Original, CHECK aus P8) | **Anhalten** (6.3) | CRITICAL mit `raw_id` |
| `OperationalError`, `InterfaceError` | Rollback, Overlay verwerfen, neu verbinden mit Backoff, Sperre neu holen, Cache leeren, Durchlauf | `DbOutage` (D3) |
| `ProgrammingError`, `NotSupportedError`, `InternalError`, sonstige Ausnahme außerhalb der Abbildung | bis zu 5 Versuche (1, 2, 4, 8, 16 s), dann Exit 1 | ERROR je Versuch, zuletzt CRITICAL |
| Sperre belegt | warten, alle `PROCESSING_LOCK_RETRY_S` erneut | einmal WARNING, Erholung INFO |
| Fehler beim SD-Abschluss (z. B. ein CHECK) | Rollback, Import bleibt `landed`, jede Runde neu versuchen; die Verarbeitung läuft weiter (O3) | ERROR einmal je Import und Prozesslauf |

### 6.2 Halbieren

Wie beim Ingestor (`plan-mqtt-ingest.md` 4.2): Rollback, Overlay verwerfen, erste Hälfte vom selben Cache-Stand aus neu verarbeiten und schreiben, dann die zweite mit dem danach gültigen Stand; Reihenfolge bleibt erhalten. Ein Batch aus einer Nachricht, der scheitert: Rollback, dann nur ihre Stand-Zeile mit `error`/`db`, `error_code` = `diag.constraint_name` bzw. SQLSTATE, `error` = Meldung des Servers. Bei 1000 Nachrichten höchstens 10 Ebenen.

### 6.3 Anhalten

Wenn auch die Fehler-Stand-Zeile einer einzelnen Nachricht scheitert, ist das ein Bug, keine Giftnachricht (ADR 0003 B5): kein Commit, `pipeline_processing_halted` = 1, CRITICAL, keine weiteren Batches. Der Prozess **läuft weiter** (Metrik-Endpunkt bleibt erreichbar, ADR 0005 B4) und wartet auf SIGTERM; Docker startet ihn nicht neu. Nach dem Fix: neues Image, Neustart.

## 7. SD-Abschluss

Nach jeder Runde (P10), je Import eine Transaktion:

1. Kandidaten: `imports` mit `status = 'landed'` ohne Zeile in `raw_messages`, die keine Stand-Zeile hat (Anti-Join über den Index `raw_messages_import`).
2. **Messreihen des Imports:** verschiedene `(device_id, run_id)` aus den Stand-Zeilen des Imports mit `run_id IS NOT NULL` und `result <> 'error'`, die in `runs` existieren.
3. **Status** (P9): `complete`, wenn
   - es keine Zeile mit `line_no = lines_total` und `error_stage = 'json'` gibt und
   - für jede Messreihe aus 2 eine Stand-Zeile des Imports mit `kind = 'run'`, gleichem `boot_id` und `seq = runs.seq_end` existiert;

   sonst `incomplete`. Eine Datei ohne Messreihe ist `complete`, wenn sie nicht abgeschnitten ist.
4. `runs.sd_imported_at` = `ts_received` der Zeilen des Imports, auch wenn schon ein früherer Import der Messreihe ihn gesetzt hat (O4), und je Messreihe ein `run_events`-Eintrag: `trigger = 'sd_import'`, `old_state = new_state = runs.state`, `source = 'sd'`, `ts` wie `sd_imported_at`, `detail` = `import_id` und Dateiname.
5. `UPDATE imports SET status = …`, Commit; INFO „SD-Import abgeschlossen“ (`import_id`, `status`), `pipeline_sd_imports_completed_total{status}`.

Ein Import mit 0 Zeilen wird beim ersten Schritt nach seinem Commit abgeschlossen. Nach einem Neuaufbau (Status zurück auf `landed`) läuft derselbe Weg, mit denselben Zeitstempeln.

## 8. Metriken und Logging

### 8.1 Metriken (ADR 0005 B4)

| Metrik | gesetzt |
|---|---|
| `pipeline_processing_messages_total{kind, source, result, error_stage}` | nach dem Commit, je Nachricht; `kind` nur aus der festen Liste (sonst `unknown`) |
| `pipeline_processing_batch_duration_seconds` (neu, ersetzt `pipeline_processing_duration_seconds{kind}`, O2) | Histogram je Batch: Abholen bis Commit, Grenzen 1 ms … 10 s |
| `pipeline_processing_batch_messages` (neu, O2) | Histogram: Nachrichten pro Batch, Grenzen 1 … 1000 |
| `pipeline_processing_lag_seconds{source}` | nach dem Commit: Commit-Zeit − `ts_received`; im Durchlauf nach einem Neuaufbau entsprechend groß |
| `pipeline_processing_backlog_messages{source}` | Fenster: nach jeder Runde ein Aggregat `count(*), min(ts_received) … GROUP BY source` über das Fenster (eine zusätzliche, kleine Abfrage); Durchlauf: einmal das Aggregat über alles zu Beginn, danach heruntergezählt |
| `pipeline_processing_backlog_oldest_seconds{source}` | `set_function`: `now − ältestes ts_received` aus demselben Aggregat, beim Abruf berechnet (P4); `0`, wenn nichts offen ist |
| `pipeline_processing_halted` | 0 beim Start, 1 beim Anhalten (6.3) |
| `pipeline_processing_rebuild_active` (neu, O9) | 1 während eines Neuaufbau-Durchlaufs (4.1), sonst 0 |
| `pipeline_sd_imports_completed_total{status}` | je abgeschlossenem Import |
| `pipeline_db_connected`, `pipeline_db_outages_total` | über `DbOutage` |

Ein Fenster, das unverarbeitete Zeilen älter als W nicht sieht, ist für den Alarm unkritisch: Steht der `processor`, wächst das Alter per `set_function` weiter, und die SQL-Regel auf `processing_backlog` sieht alles.

### 8.2 Logging (ADR 0004 D2)

Start mit Version und Konfiguration (INFO), Stopp (INFO), Sperre belegt / erhalten (WARNING / INFO), DB-Ausfall über `DbOutage`, Durchlauf begonnen / beendet mit Anzahl und Dauer (INFO), SD-Import abgeschlossen (INFO), unerwartete Ausnahme in einer Nachricht (ERROR, A2), Schema-/Rechte-/Programmfehler (ERROR, zuletzt CRITICAL), Anhalten (CRITICAL). Keine Zeile pro Nachricht.

### 8.3 Alarme und Dashboard

- Neue Regel „Fehler in der Verarbeitung (MQTT)“ nach P17, `for` sofort, in `pipeline.yaml`.
- Das Dashboard „Pipeline-Gesundheit“ hat den Abschnitt „Verarbeitung (processor)“ schon; das Panel „Dauer pro Nachricht (p95)“ wird zu „Dauer pro Batch (p95)“, dazu ein Panel „Nachrichten pro Batch“ (O2).
- **Neuaufbau (O9):** Die vier Regeln „Verzug MQTT/SD (DB/Prometheus)“ und die Regel aus P17 schweigen, solange `pipeline_processing_rebuild_active` = 1. Prometheus-Regeln: `… unless on() max(pipeline_processing_rebuild_active) == 1`; SQL-Regeln: zweite Abfrage aus Prometheus in derselben Grafana-Regel, Bedingung `$A > Schwelle && $B == 0` (fehlt der Gauge, zählt er als 0, die Alarme greifen). Neue Regel „Neuaufbau ohne Fortschritt“: `max(pipeline_processing_rebuild_active) == 1` und `increase(pipeline_processing_messages_total[5m]) == 0`, `for` 5 min. Startet der `processor` während des Neuaufbaus neu, ist `raw_processing` nicht mehr leer; danach greifen die Alarme wieder (bewusst hingenommen).
- Während des Neuaufbaus verarbeitet der `processor` auch Live-Nachrichten erst, wenn der Durchlauf sie erreicht (Sortierreihenfolge, 4.4); Grafana zeigt so lange keine neuen Daten. `rebuild-raw` weist darauf hin.
- Die SQL-Regeln „Verzug (DB)“ lesen `processing_backlog` jede Minute vollständig; die Dauer wird in Schritt 13 gemessen (ADR 0005 A4, offen).

## 9. Neuaufbau

`uv run tools/dev.py rebuild-raw [--yes]` (P15):

1. Rückfrage (Text nennt, was geleert wird), außer mit `--yes`.
2. `docker compose stop processor`.
3. `docker compose --profile pipeline run --rm migrate python -m pipeline.migrate.rebuild`: meldet sich als `migrator` an, `pg_try_advisory_lock(PROCESSOR_LOCK_ID)`; belegt → Abbruch mit Hinweis „processor läuft noch“, Exit 1. Sonst in **einer** Transaktion:
   - `TRUNCATE … RESTART IDENTITY` über `raw_processing`, `measurements`, `tcs_captures`, `telemetry`, `alerts`, `errors`, `logs`, `command_acks`, `commands`, `device_status`, `annotations`, `run_events`, `run_tags`, `run_captures`, `runs`, `sessions`, `boots`, `devices`, `clock_corrections`;
   - `UPDATE imports SET status = 'landed' WHERE status IN ('complete', 'incomplete')`.
   - Unverändert: `raw_messages`, `imports` (bis auf den Status), `ingest_events`, `device_notes`, `run_notes`, `schema_migrations`.
4. `docker compose start processor`; er findet `raw_processing` leer und beginnt einen Neuaufbau-Durchlauf (`pipeline_processing_rebuild_active` = 1, Verzugs-Alarme schweigen, 8.3).
5. Hinweis: Bis zum Ende des Durchlaufs erscheinen keine neuen Daten in Grafana; geschätzte Dauer aus der Zahl der Nachrichten (÷ ~1.500/s).

Die Liste der Tabellen steht einmal in `rebuild.py`. Ein Integrationstest prüft, dass sie genau die Tabellen mit Schreibrecht für `processor` plus `clock_corrections` enthält (über `information_schema.table_privileges`), damit eine neue Tabelle nicht vergessen wird.

PowerShell: derselbe Befehl, `uv run tools/dev.py rebuild-raw --yes`.

## 10. Konfiguration

Konstanten in `config/pipeline.py` (ADR 0004 E2); Namen von mir gewählt:

| Konstante | Wert |
|---|---|
| `PROCESSOR_LOCK_ID` | feste Zahl, verschieden von `pipeline.migrate.LOCK_ID` |
| `PROCESSING_MAX_BATCH` | 1000 |
| `PROCESSING_POLL_S` | 1,0 |
| `PROCESSING_WINDOW_S` | 600 |
| `PROCESSING_SWEEP_INTERVAL_S` | 3600 |
| `PROCESSING_LOCK_RETRY_S` | 10 |
| `PROCESSING_STOP_TIMEOUT_S` | 8,0 |
| `PROCESSING_FATAL_RETRY_PAUSES_S` | (1, 2, 4, 8, 16) |
| `DB_RECONNECT_MIN_S` / `_MAX_S`, `DB_CONNECT_OPTIONS` | vorhanden |

`compose.yaml` hat den Dienst `processor` mit Rolle, Passwort und Kommando schon; keine Änderung. `.env` braucht `RAW_DB_PROCESSOR_PASSWORD` (vorhanden).

## 11. Migrationen

| Datei | Änderung |
|---|---|
| `003_hypertables.sql` | CHECKs aus P8 in `raw_processing` (`raw_processing_error_fields`, `raw_processing_duplicate_of`, `raw_processing_duplicate_of_not_self`) |
| `003_hypertables.sql` | partielle Indizes: `raw_processing_first_data (device_id, run_id, seq, source) WHERE kind = 'data' AND result IN ('ok','superseded')`; `raw_processing_first_boot (device_id, boot_id, kind, seq, source) WHERE kind <> 'data' AND seq IS NOT NULL AND result IN (…)`; `raw_processing_first_uuid (kind, record_uuid) WHERE record_uuid IS NOT NULL AND result IN (…)` |
| `005_views.sql` | `processing_anomalies`: Zweig `duplicate_of_self` entfällt (jetzt CHECK) |

Geändert wird direkt in `003`/`005` (O6, erlaubt bis zur ersten echten Messreihe, ADR 0001 E1); danach lokal `uv run tools/dev.py reset-raw-db` (löscht die Testnachrichten).

## 12. Tests

### 12.1 Voraussetzung: `picosim` Schritt 3

Nach `plan-simulator.md` (aktualisiert am 2026-10-06): `faults.py` für den MQTT-Weg mit allen Störungen aus dessen §6 und den Fällen aus P11–P14, Manifest mit erwartetem `result`/`error_stage` je Nachricht. Daraus kommen die Szenario-Tests in 12.3.

### 12.2 Unit-Tests (`tests/unit/`)

| Test | prüft |
|---|---|
| `test_processing_parse.py` | jede Zeile aus 5.1: Ersatzzeile, `unknown`, `status`, `json` (auch abgeschnitten), `schema` (`v` = 1, fehlendes `k`, falscher Wert), `mapping` (Topic-Art, `dev`, `alarm_id`, Ziel eines `cmd`, Laptop-Typ auf SD); Orakel sind die Szenarien von `picosim` mit ihren erwarteten Ergebnissen (statt kopierter Beispiele aus dem Schema-Repo) |
| `test_processing_timebase.py` | `synced`/`estimated`, Anker, `uptime_ms` gerundet |
| `test_processing_mapping.py` | je Art aus 5.3 die Zeilen und Ereignisse; Platzhalter-Reihenfolgen (Daten vor Start, Ende vor Start → P14, Start nach Platzhalter im selben Batch); `superseded`; P12 (`run_boot_mismatch`, `ds18b20_rom_mismatch`, Platzhalter-Boot ohne Prüfung); Fehler hinterlässt nichts im Overlay |
| `test_processing_dedup.py` | Kopien im Batch, `duplicate`/`conflict` per Modellvergleich, erste Kopie mit `error` zählt nicht |
| `test_processing_batch.py` | mit Fake-Writer: Halbieren bis zur Nachricht, Reihenfolge erhalten, Cache-Stand je Hälfte, Fehler-Stand-Zeile; Anhalten, wenn sie scheitert; Einordnung der Ausnahmen (6.1), Ende nach 5 Versuchen; Ausnahme in der Abbildung → `error` mit Klassennamen und ERROR-Log |
| `test_processing_scenarios.py` | `picosim`-Szenarien offline (`MemoryBus`) → `RawRow` → Kern ohne DB; Ergebnisse gegen das Manifest |

### 12.3 Integrationstests (`tests/integration/`, Marker `integration`)

Fixtures: `raw_db` (vorhanden), dazu `processor` (Kern in-process gegen `raw_db` für die meisten Tests; als Subprozess für Stopp, Sperre, Anhalten) und Builder `insert_raw(...)`/`insert_import(...)` als Rolle `ingestor`.

| Test | Ablauf | erwartet |
|---|---|---|
| Rechte | alle Statements aus 5.4 als `processor` | keine Rechtefehler |
| Constraints | Stand-Zeilen, die P8 verletzen | abgelehnt |
| Indizes | `EXPLAIN` der Suche nach ersten Kopien und der Fensterabfrage | partielle Indizes genutzt, Chunks ausgeschlossen |
| Szenarien Ende zu Ende | `picosim` (`happy_path`, `session_three_picos`, `manual_stop`, `reboot_mid_run`, `unsynced_start`, `device_start`, `alerts_and_errors`, `command_rejections`, nach Schritt 1 auch `mqtt_outage`, `duplicates_and_conflicts`, `garbage`, `mapping_rules`) → Broker → Ingestor → `processor` | `assert_db_matches_manifest` (Simulator-Plan Schritt 4): `raw_processing`, Datentabellen, `runs_current` |
| DB-Fehler im Batch | eine Nachricht, die erst die DB ablehnt (z. B. Ende vor Start) | Stand-Zeile `error`/`db` mit Constraint-Name, übrige `ok` |
| Trigger-Fehler | Stand-Zeile für ein nicht vorhandenes Original erzwingen | `halted` = 1, Prozess lebt, keine weiteren Batches |
| DB-Ausfall | DB pausieren, fortsetzen | alles verarbeitet, keine Stand-Zeile doppelt, `pipeline_db_outages_total` = 1 |
| spät committete Zeile | SD-Transaktion offen halten, MQTT-Nachrichten verarbeiten lassen, dann committen | SD-Zeilen werden im Fenster gefunden; jenseits von W im nächsten Durchlauf |
| Sperre | zweiten `processor` starten | wartet mit WARNING; übernimmt nach dem Stopp des ersten |
| SD-Abschluss | Builder: Datei mit Ende, ohne Ende, abgeschnitten, ohne Messreihe, zweite Kopie, Start nur auf SD (MQTT ohne Start) | `complete`/`incomplete` nach P9, `sd_imported_at`, `run_events`, `superseded`, `duplicate` |
| geordneter Stopp | SIGTERM während eines großen Rückstaus | Exit 0 innerhalb von 10 s, nichts halb geschrieben |
| Neuaufbau | Szenarien verarbeiten, Tabellen sichern, `pipeline.migrate.rebuild`, neu verarbeiten | Tabellen gleich (außer `processed_at`), `imports.status` wieder gesetzt; Abbruch, solange ein `processor` die Sperre hält; Tabellenliste vollständig (9); `pipeline_processing_rebuild_active` während des Durchlaufs 1, danach 0 |

## 13. Offene Fragen

### 13.1 Entschieden (2026-10-06)

| # | Frage | Entscheidung |
|---|---|---|
| O1 | Schreibweg der Datentabellen | `COPY` direkt in die Zieltabelle, ohne `ON CONFLICT`; übersieht P7 eine erste Kopie, wird die Nachricht `error`/`db` (sichtbar, Behebung über Neuaufbau). Verworfen: temporäre Tabelle + `ON CONFLICT DO NOTHING` (verwirft die Zeile still, Stand-Zeile `ok` ohne Zeile); temporäre Tabelle + `RETURNING` mit Nachsuche (richtige Einordnung, verdeckt aber Fehler in P7, mehr Code). Weicht von der Formulierung in ADR 0006 M2 ab |
| O2 | Dauer-Metrik bei Batches | eigene Metriken `pipeline_processing_batch_duration_seconds` und `pipeline_processing_batch_messages`; `pipeline_processing_duration_seconds{kind}` entfällt (ADR 0005 B4 und Dashboard anpassen). Verworfen: Batchdauer ÷ Anzahl je Nachricht beobachten (verfälscht die Zählungen) |
| O3 | Fehler beim SD-Abschluss | Import bleibt `landed`, ERROR einmal je Import und Prozesslauf, jede Runde neu versuchen; die Verarbeitung läuft weiter. Verworfen: 5 Versuche, dann Ende (blockiert alles) |
| O4 | `sd_imported_at` bei einem zweiten Import derselben Messreihe | überschreiben, jedes Mal ein `sd_import`-Ereignis. Verworfen: nur beim ersten Import setzen |
| O5 | zweite `info`- bzw. `run`-Nachricht derselben Quelle mit anderer `seq` | `conflict` mit `duplicate_of` auf die füllende Nachricht; `superseded` bleibt der zweiten Quelle vorbehalten (ADR 0003 C1). Löst über P17 einen Alarm aus |
| O6 | Migrationen | direkt in `003`/`005`, lokale DB neu anlegen. Verworfen: neue `007` |
| O7 | Dokumentation | eigenes ADR (wie ADR 0006 + Plan), Hinweise „angepasst durch ADR …“ in 0002, 0003, 0005. Nummer: 0009, weil 0008 inzwischen das Backup-ADR belegt (im Haupt-Checkout, Stand 2026-10-07) |
| O8 | unbekannte Schlüssel beim Vergleich | ignorieren, der Vertrag ist das Modell. Verworfen: zusätzlich das rohe JSON vergleichen |
| O9 | Verzugs-Alarme während eines Neuaufbaus | Gauge `pipeline_processing_rebuild_active` (Durchlauf, der mit leerer `raw_processing` begann); die vier Verzugs-Regeln und P17 schweigen, solange er 1 ist; neue Regel „Neuaufbau ohne Fortschritt“ (8.3). Verworfen: hinnehmen; Stummschaltung per Grafana-API aus `rebuild-raw` (feste Dauer, Zugangsdaten); Marke in einer eigenen Tabelle (übersteht Neustarts, Tabelle und Anti-Join mehr) |

### 13.2 Offen

Keine.

Geändert werden nach der Umsetzung (Schritt 12): ADR 0002 (`run_events`: `finished → finished`; `devices.first_seen` bei Notizen; DS18B20-Prüfung nur bei bekannter ROM), ADR 0003 (offene Punkte des `processor`, D2 „Ende in dieser Datei“, Lücke aus 4.4, Ablauf des Neuaufbaus), ADR 0005 (A4 Intervall, B4 Batch-Metriken nach O2 und `rebuild_active`, C2 Alarm P17, Bedingung für den Neuaufbau, „Neuaufbau ohne Fortschritt“), ADR 0006 (M2: Schreibweg des `processor` ohne temporäre Tabelle, O1), architecture.md §4.4, §8 (`rebuild-raw`), §10.

## 14. Umsetzung in Schritten

Jeder Schritt endet mit grünen Tests und `uv run tools/dev.py check`.

| Schritt | Inhalt | Prüfung |
|---|---|---|
| 1 | `picosim` Schritt 3 nach `plan-simulator.md` (`faults.py`, Szenarien, Manifest mit erwarteten Ergebnissen) ✅ 2026-10-06 | Tests des Simulators |
| 2 | Migrationen (11), lokale DB neu | Integrationstests Constraints, Indizes, Rechte; ✅ 2026-10-06 (`tests/integration/test_processing_schema.py`), lokale DB noch nicht neu angelegt |
| 3 | Konstanten, `rows.py`, `parse.py`, `keys.py`, `timebase.py` | `test_processing_parse`, `test_processing_timebase`; ✅ 2026-10-07 |
| 4 | `state.py`, `mapping/` | `test_processing_mapping`; ✅ 2026-10-07 (`mapping/` gebündelt in `records.py`, `meta.py`, `laptop.py`, `common.py`) |
| 5 | `dedup.py` (Batch-Teil) und Kern ohne DB | `test_processing_dedup`, `test_processing_scenarios`; ✅ 2026-10-07 (Kern als eigenes Modul `core.py`, `batch.py` legt in Schritt 6 DB und Halbieren darum) |
| 6 | `writes.py`, `batch.py` mit Halbieren und Anhalten, DB-Teil von `dedup.py` | `test_processing_batch`; Integration: DB-Fehler im Batch, Trigger-Fehler; ✅ 2026-10-11 (Lesen aus der DB in eigenem Modul `queries.py`, Integration in `tests/integration/test_processing_db.py`) |
| 7 | `fetch.py`, `lock.py`, `service.py`, `__main__.py` | Integration: Szenarien Ende zu Ende (ohne Störungen), DB-Ausfall, spät committete Zeile, Sperre, Stopp; ✅ 2026-10-11 (`tests/integration/test_processing_service.py`; Dienste als Subprozess in `tests/integration/services.py`) |
| 8 | `imports.py` | Integration: SD-Abschluss; ✅ 2026-10-11 (`tests/integration/test_processing_imports.py`) |
| 9 | `metrics.py`, Logging, Alarm P17, Bedingung für den Neuaufbau an den Verzugs-Regeln und P17, Regel „Neuaufbau ohne Fortschritt“ (8.3), Dashboard (O2) | Metriken im Endpunkt, Regeln in Grafana geladen; Alarme schweigen bei `rebuild_active` = 1 und greifen, wenn der Gauge fehlt; ✅ 2026-10-11 (alle Regeln in einem Grafana-13-Container geladen geprüft; SQL-Verzug über Ausdruck `$A * (1 - $B)`, `B` = `max(pipeline_processing_rebuild_active) or vector(0)`) |
| 10 | `migrate/rebuild.py`, `tools/dev.py rebuild-raw` | Integration: Neuaufbau; ✅ 2026-10-11 (`tests/integration/test_processing_rebuild.py`: dieselben Tabellen nach dem Neuaufbau, Abbruch bei gehaltener Sperre, Tabellenliste gegen die Rechte) |
| 11 | Szenarien mit Störungen aus Schritt 1, `assert_db_matches_manifest` (Simulator-Plan Schritt 4) | Integration: alle Szenarien; ✅ 2026-10-11 (`tests/integration/test_processing_e2e.py`, alle 12 Szenarien über Mosquitto → Ingestor → processor, danach Neustart des Ingestors mit erneut zugestellten Retained-Nachrichten; `tests/integration/manifest_check.py`) |
| 12 | Doku: ADR 0009 (O7), Anpassungen ADR 0002/0003/0005, architecture.md, README (Dienst starten, Neuaufbau) | Review; ✅ 2026-10-11 (ADR 0009; Hinweise in ADR 0002, 0003, 0005, 0006; architecture.md §4.4, §8, §10; README) |
| 13 | Messung: Rückstau (`soak_1h --pace instant`, ~105.000 Nachrichten), Neuaufbau, Dauer der Abfragen (Fenster, Durchlauf, `processing_backlog`); Startwerte der Verzugs-Schwellen prüfen (ADR 0005, offen) | Ergebnisse im Plan bzw. ADR 0009; ✅ 2026-10-11 (Abschnitt 16) |

## 15. Annahmen, die vor dem Betrieb geprüft werden

| Annahme | Prüfung |
|---|---|
| Fensterabfrage schließt alte Chunks zur Laufzeit aus (`now()`), Durchlauf nutzt Ordered Append | `EXPLAIN` im Integrationstest (Schritt 2/7) |
| Grafana 13 erlaubt in einer Alarmregel eine SQL- und eine Prometheus-Abfrage mit gemeinsamer Bedingung (O9) | Regel laden und auslösen (Schritt 9) |
| `COPY` direkt in die Datentabellen ist nicht teurer als der Weg über die temporäre Tabelle aus M2 | Messung (Schritt 13) |
| partielle Indizes werden von der Suche nach ersten Kopien genutzt, auch mit `unnest` | `EXPLAIN` (Schritt 6) |
| der Existenz-Trigger auf `raw_processing` kostet bei `COPY` mit 1000 Zeilen wenig | Messung (Schritt 13) |
| `validate_json` meldet ungültiges JSON als Fehlertyp `json_invalid`, getrennt von Schemafehlern | Unit-Test (Schritt 3) |
| ein Session-Advisory-Lock fällt beim Verbindungsabbruch weg | Integrationstest Sperre (Schritt 7) |
| `COPY` in eine Hypertable mit FKs braucht nur `INSERT` | Integrationstest Rechte (Schritt 2) |

## 16. Messung (Schritt 13)

Gemessen am 2026-10-11 mit [`benchmarks/processor/measure.py`](../benchmarks/processor/measure.py) auf einem Mac (Apple Silicon) mit OrbStack: TimescaleDB 2.30.1 im Container, `processor` in-process (der echte `ProcessorService`, Rolle `processor`), Szenario `soak_1h` (3 Picos × 10 Hz × 1 h, `--pace instant`) als `ingestor` vorab angelandet. Die DB-CPU ist nicht getrennt gemessen.

| Messung | Ergebnis |
|---|---|
| Nachrichten in `raw_messages` | 105.220 |
| Rückstau abbauen (Start mit leerer `raw_processing` = Neuaufbau-Durchlauf) | 28,2 s, **~3.700 Nachrichten/s** |
| CPU des `processor` | 12,5 s, **~119 µs pro Nachricht** (Parsen, Abbilden, Schreiben aus Sicht des Clients) |
| Neuaufbau: `TRUNCATE … RESTART IDENTITY` | 0,08 s |
| Neuaufbau: erneut verarbeiten | 28,4 s, ~3.700 Nachrichten/s |
| Fensterabfrage (alles verarbeitet) | 15 ms |
| erster Batch eines Durchlaufs (alles verarbeitet, liest alles) | 100 ms |
| `SELECT count(*) FROM processing_backlog` (Grafana-Regel „Verzug (DB)“) | 24 ms |
| Größe: `raw_messages` / `raw_processing` / `measurements` / `tcs_captures` | 190 / 30 / 27 / 142 MB |

**Einordnung:**

- Die Schätzung aus Abschnitt 1 (≥ ~1.500 Nachrichten/s) wird gut erreicht. Eine SD-Datei mit 86.000 Zeilen braucht damit ~25 s; ein Neuaufbau eines Monats bei 3 Nachrichten/s (~8 Mio. Nachrichten) ~35–40 min, nicht 1–2 h.
- `raw_processing` ist mit ~16 % von `raw_messages` etwas größer als die ~10 % aus ADR 0003 B3; die partiellen Indizes kommen hinzu.
- Die Abfragen bleiben bei dieser Menge im zweistelligen Millisekundenbereich; die Grafana-Regel auf `processing_backlog` (jede Minute, liest alles) ist vorerst unkritisch, wächst aber linear (ADR 0009, offene Punkte).
- **Verzugs-Schwellen** (ADR 0005, Startwerte): MQTT 2 min passt (live ~1 s Batch-Frist des Ingestors plus ~1 s Polling). SD 30 min ist großzügig: Eine große Datei ist nach ~1 min verarbeitet. Die Startwerte bleiben unverändert; ob SD auf z. B. 10 min sinken soll, ist deine Entscheidung (ADR 0009, offene Punkte).

