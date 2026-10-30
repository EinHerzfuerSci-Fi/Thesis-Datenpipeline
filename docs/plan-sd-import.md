# Plan: SD-Importer (`sd-importer`)

Stand: 2026-10-20
Status: umgesetzt (2026-10-22), Abweichungen in [Abschnitt 16](#16-umsetzung-2026-10-22); Entscheidungen in [ADR 0012](adr/0012-sd-importer.md)
Basis: [ADR 0002](adr/0002-rohdaten-db-spalten.md) (`imports`, `raw_messages`), [ADR 0003](adr/0003-ingest-elt.md) D, [ADR 0004](adr/0004-logging.md) (D2, D3), [ADR 0005](adr/0005-metriken.md) B3, [ADR 0006](adr/0006-mqtt-ingest.md) (gemeinsame Bausteine), [ADR 0009](adr/0009-processor.md) D, [`plan-mqtt-ingest.md`](plan-mqtt-ingest.md) (2.3, 4.2, 4.5), [`plan-simulator.md`](plan-simulator.md) (`SdSink`, §6)

## 1. Ziel

Der SD-Importer (`src/pipeline/sd_import/`, Dienst `sd-importer`, Rolle `ingestor`) bringt JSONL-Dateien von der SD-Karte unverändert in die Rohdaten-DB: Originaldatei ins Archiv, eine `imports`-Zeile (`landed`) und alle nicht leeren Zeilen in `raw_messages` (`source = sd`) in einer Transaktion. Alles Weitere macht der `processor` (ADR 0003); er schließt den Import auch ab (`complete`/`incomplete`, ADR 0009 D).

| Anforderung | Quelle |
|---|---|
| eine Transaktion pro Datei, `landed`; `failed` nur bei „Datei leer“ | ADR 0003 D1, ADR 0012 D3 |
| SHA-256, dieselbe Datei nie zweimal | ADR 0002 `imports` |
| Original im Archiv, bevor die DB es kennt | ADR 0012 C1, ADR 0008 H |
| `ts_received` = `imported_at` für alle Zeilen | ADR 0009, offener Punkt |
| ungültige Bytes ersetzen, `decode_note` | ADR 0003 C3 |
| Dienst mit Inbox und CLI im Container, Kern auch für einen späteren HTTP-Endpunkt | ADR 0012 A |
| Metriken B3, Logging D2, geordnetes Beenden | ADR 0005, ADR 0004 |

Erwartet: Eine 24-h-Datei bei 1 Hz (~86.000 Zeilen, ~170 MB) ist in wenigen Sekunden angelandet (`COPY`, ADR 0006 M2); der `processor` braucht danach ~25 s (ADR 0009, offener Punkt).

**Nicht Teil dieses Plans:** der Grafana-Endpunkt (ADR 0012 A3), Firmware-Format, Auswertung.

## 2. Entscheidungen

Alle in ADR 0012 (Überblick). Die Nummern dort (A1 … F) verwendet der Rest des Plans. Vorschläge von mir sind als solche markiert.

## 3. Modulschnitt (Vorschlag)

### 3.1 `src/pipeline/sd_import/`

| Datei | Inhalt |
|---|---|
| `__main__.py` | typer-App: `serve` (Dienst, Standard ohne Argument) und `import <pfad>…` (CLI). `setup_logging()`, Settings, Startmeldung mit Version; nur `serve` startet `start_metrics_server()` (ADR 0005 A) |
| `files.py` | Filter aus D1 (`is_candidate(path)`: `*.jsonl`, keine versteckten Teile im Pfad, nicht unter `known/`, kein `*.part`); `walk(root)` rekursiv; Stillstand (B2): `Stability` merkt sich Größe und mtime je Pfad und meldet `ready` erst, wenn beide `SD_STABLE_S` lang gleich sind |
| `archive.py` | `archive_path(imported_at, digest, name)` (C3); `copy_hashing(src, archive_root) -> Staged` kopiert in eine temporäre Datei im Archiv, hasht dabei, fsync; `Staged.commit()` benennt atomar um (bzw. erkennt eine vorhandene Datei mit gleichem Inhalt) und setzt `0444`; `Staged.discard()` |
| `lines.py` | `iter_lines(fp) -> Iterator[Line]` (D2): trennt an `\n`, Zeilennummer ab 1, `decode_payload()` je Zeile, überspringt leere; zählt Übersprungenes |
| `land.py` | eine Transaktion (5.2): `imports`-Zeile, Zeilen blockweise per `copy_raw_messages()` in Savepoints, Halbieren und Ersatzzeile (E1) |
| `core.py` | `import_file(conn_factory, path, *, archive_root, clock) -> ImportResult` (A1): Ablauf aus 4.1; kennt weder Inbox noch Terminal |
| `inbox.py` | `InboxWatcher`: watchdog-`Observer` auf `SD_INBOX_DIR` plus Scan alle `SD_POLL_S` (B1); Warteliste je Pfad; nach dem Ergebnis löschen bzw. nach `known/` verschieben (C2) |
| `service.py` | `ImportService`: Verbindung, Watcher, ein Worker, Fehlerklassen (6), Beenden |
| `cli.py` | `import`: Pfade sammeln (Datei oder Ordner, Filter aus D1), je Datei `import_file`, Ausgabe einer Zeile je Datei, Exit-Code (ADR 0012 A2) |
| `metrics.py` | Metriken aus 7.1 |

### 3.2 Außerhalb des Pakets

| Datei | Inhalt |
|---|---|
| `src/pipeline/common/config/pipeline.py` | Konstanten aus 8 |
| `compose.yaml` | Dienst `sd-importer` (9.1); Kommentar zum noch fehlenden Dienst anpassen |
| `infra/prometheus/prometheus.yml` | Scrape-Ziel `sd-importer:8000` |
| `tools/dev.py` | Befehl `sd-import` (9.2) |
| `infra/grafana/dashboards/` | Panels „SD-Import“ im Dashboard „Pipeline-Gesundheit“ (ADR 0005 C1) |
| `simulator/src/picosim/` | `SdSink` (11.1) |

Geteilt mit dem MQTT-Ingest (`plan-mqtt-ingest.md` 2.3): `decode.py`, `raw_store.py` (`RawMessage`, `copy_raw_messages`, `fallback_message`), `lifecycle.py`, `db.py`/`DbOutage`, `log.py`, `metrics.py`.

## 4. Ablauf

### 4.1 Kern: eine Datei (`import_file`)

1. `imported_at = now()` (UTC), `log_context(file_name=…)`; INFO „Datei erkannt“.
2. **Archiv vorbereiten:** `copy_hashing()` liest die Quelle einmal, schreibt `data/archive/.tmp/<uuid>` und berechnet SHA-256; fsync. Lesefehler → `unreadable` (6).
3. **Bekannt?** `SELECT 1 FROM imports WHERE file_hash = %s` → ja: `discard()`, Ergebnis `known`.
4. **Archivieren:** `commit()` → `<YYYY-MM-DD>/<hash[:12]>_<name>`, `0444`. Existiert die Datei schon mit gleichem Hash (früherer Versuch, C1), wird sie wiederverwendet.
5. **Anlanden** (5.2) aus der **Archivdatei**. `UniqueViolation` auf `file_hash` → `known` (gleichzeitiger Import, A1). Keine Zeile übrig → `failed` „Datei leer“ (D3).
6. Ergebnis `landed` (`import_id`, `lines_total`, übersprungene Zeilen, Zeilen mit `decode_note`) bzw. `known`/`failed`; INFO „Datei angelandet“ bzw. ERROR „Datei leer“.

Die Quelle wird vom Kern nie verändert (C4).

### 4.2 Dienst (`serve`)

- Beim Start: Ordner `known/` und `.tmp/` anlegen, alte temporäre Dateien in `.tmp/` löschen (Reste eines Absturzes vor Schritt 4), voller Scan der Inbox.
- watchdog meldet `created`, `modified`, `moved` → Pfad in die Warteliste; der Scan alle `SD_POLL_S` legt alle Kandidaten ebenso hinein (B1).
- Ein Worker nimmt Pfade, prüft den Stillstand (B2; noch nicht stabil → zurück in die Warteliste, DEBUG) und ruft `import_file`. Danach:

| Ergebnis | Inbox |
|---|---|
| `landed`, `failed` | Datei löschen (Original im Archiv) |
| `known` | nach `known/<relativer Pfad>` verschieben, INFO; gibt es den Namen dort schon, mit Suffix `-<n>` |
| `unreadable`, Archiv- oder DB-Fehler | liegen lassen; ERROR einmal je Datei und Prozesslauf; neuer Versuch im nächsten Scan |

- Andere Dateien (D1): WARNING einmal je Datei und Prozesslauf, liegen lassen. Leere Unterordner bleiben (Vorschlag).
- `pipeline_sd_inbox_files` = Kandidaten in der Inbox außerhalb von `known/` (beim Scan gesetzt).

### 4.3 CLI (`import`)

`uv run tools/dev.py sd-import <pfad>…` (9.2) startet im Container `python -m pipeline.sd_import import /import/<n>/…`. Je Datei eine Zeile, z. B.:

```text
landed   import_id=17 lines=86412 skipped=1   2026-10-20/3f9a0c1b2d4e_run_0007.jsonl
known                                         run_0006.jsonl
failed   Datei leer                           boot_0003.jsonl
```

Exit 0, wenn alle Dateien `landed` oder `known` sind, sonst 1. Keine Metriken; Logs als JSON auf stderr wie bei allen Diensten, die Ergebniszeilen auf stdout.

## 5. Lesen und Schreiben

### 5.1 Zeilen (D2)

- Lesen in Blöcken von 1 MiB, Trennen an `\n`; ein Rest ohne `\n` am Dateiende ist die letzte Zeile.
- `decode_payload(raw)`; ist `text.strip()` leer → überspringen und zählen.
- `\r` bleibt im `payload` (Vorschlag, ADR 0012 D2).
- Je Zeile ein `RawMessage(ts_received=imported_at, source="sd", payload, import_id, line_no, decode_note)`; `topic`, `device_id`, `mqtt_*` `NULL` (D4).

### 5.2 Transaktion

`lines_total` steht in der `imports`-Zeile, ist aber erst nach dem Lesen bekannt, und `ingestor` darf nicht `UPDATE`. Daher zwei Durchgänge über die Archivdatei (Vorschlag):

1. **Zählen:** `lines_total` = `line_no` der letzten nicht leeren Zeile, dazu Anzahl der übersprungenen Zeilen. Bleibt keine Zeile übrig: nur die `imports`-Zeile mit `status = 'failed'`, `error = 'Datei leer'`, `lines_total = 0` schreiben (D3).
2. **Schreiben** in einer Transaktion:
   1. `INSERT INTO imports (file_hash, file_name, archive_path, imported_at, status, lines_total) VALUES (…, 'landed', …) RETURNING import_id`
   2. Zeilen in Blöcken zu `SD_COPY_BLOCK` (1000) je Savepoint per `copy_raw_messages()`.
   3. Commit.

Verworfen: alle Zeilen im Speicher halten (bis ~170 MB Text, ~86.000 Objekte; ginge, aber zwei Durchgänge kosten bei Dateien dieser Größe nur Millisekunden bis Sekunden).

**Halbieren (E1):** Lehnt die DB einen Block ab (`DataError`, `IntegrityError` außer `UniqueViolation` auf `file_hash`), Rollback zum Savepoint, Block halbieren, bis die Zeile gefunden ist; dann `fallback_message(row, original_bytes, exc)`. Dafür hält der Block die Originalbytes seiner Zeilen. Scheitert die Ersatzzeile, Rollback der ganzen Transaktion, ERROR, Datei bleibt liegen.

### 5.3 Länge der Transaktion

`ts_received` liegt am Beginn der Transaktion. Dauert sie länger als `PROCESSING_WINDOW_S` (600 s), findet der `processor` die Zeilen erst im stündlichen Durchlauf (ADR 0009, B1). Bei Sekunden pro Datei ist das kein Problem; die Messung in Schritt 8 prüft es.

## 6. Fehlerbehandlung

Einordnung der Ausnahmen wie beim MQTT-Ingest (`plan-mqtt-ingest.md` 4.5).

| Fall | Dienst | CLI | Log |
|---|---|---|---|
| Datei nicht lesbar (`OSError` beim Lesen der Quelle) | liegen lassen, nächster Scan | Exit 1 | ERROR einmal je Datei und Lauf |
| Archivieren scheitert (`OSError` im Archiv) | `.tmp` aufräumen, liegen lassen | Exit 1 | ERROR „Archivieren gescheitert“ |
| DB nicht erreichbar (`OperationalError`) | `DbOutage`: neu verbinden mit Backoff (`DB_RECONNECT_MIN_S` … `_MAX_S`), dieselbe Datei erneut | 3 Versuche (Vorschlag), dann Exit 1 | WARNING, nach 3 min ERROR (ADR 0004 D3) |
| Zeile abgelehnt | Halbieren, Ersatzzeile (5.2) | ebenso | ERROR mit Stacktrace je Ersatzzeile |
| Schema-, Rechte-, Programmfehler | 5 Versuche (1, 2, 4, 8, 16 s), dann CRITICAL, Exit 1 | Exit 1 | ERROR, zuletzt CRITICAL |
| SIGTERM | laufende Transaktion zurückrollen, Datei bleibt, Exit 0 innerhalb `SD_STOP_TIMEOUT_S` | Strg+C: ebenso, Exit 130 | INFO |

Die Archivdatei aus einem gescheiterten Versuch bleibt liegen und wird beim nächsten Versuch wiederverwendet (4.1, Schritt 4). Kommt die Datei nie wieder (z. B. von Hand gelöscht), bleibt eine verwaiste Archivdatei; sie ist harmlos und zeigt sich beim Abgleich Archiv ↔ `imports` (Abfrage in 7.3).

## 7. Metriken und Logging

### 7.1 Metriken (ADR 0005 B3, ergänzt)

| Metrik | Typ | Labels | neu |
|---|---|---|---|
| `pipeline_sd_imports_total` | Counter | `status` (`landed`, `failed`, `known`) | `known` |
| `pipeline_sd_lines_total` | Counter | – | |
| `pipeline_sd_decode_notes_total` | Counter | – | |
| `pipeline_sd_lines_skipped_total` | Counter | – | ✅ (D2) |
| `pipeline_sd_fallback_lines_total` | Counter | – | ✅ (E1) |
| `pipeline_sd_import_duration_seconds` | Histogram (1 s … 30 min, ADR 0005 A3) | – | |
| `pipeline_sd_inbox_files` | Gauge | – | |

Dazu die gemeinsamen `pipeline_db_*`- und `pipeline_log_*`-Metriken.

### 7.2 Logging (ADR 0004 D2, ergänzt)

| Ereignis | Level | `ctx` |
|---|---|---|
| Datei erkannt | INFO | `file_name` |
| Datei angelandet | INFO | `import_id`, `lines_total`, `lines_skipped` |
| Datei bekannt, nach `known/` | INFO | `file_name`, `import_id` der früheren Zeile |
| Datei leer → `failed` | ERROR | `import_id`, `error` |
| Datei nicht lesbar | ERROR (einmal je Datei und Lauf) | `file_name`, `reason` |
| andere Datei in der Inbox | WARNING (einmal je Datei und Lauf) | `file_name` |
| Archivieren gescheitert | ERROR | `file_name` |
| Ersatzzeile | ERROR mit Stacktrace | `import_id`, `line_no` |
| noch nicht fertig kopiert | DEBUG | `file_name` |

### 7.3 Dashboard und Alarme

Panels im Dashboard „Pipeline-Gesundheit“: Importe je Status, Zeilen, übersprungene Zeilen, Ersatzzeilen, Dauer (p95), Inbox. Kein neuer Alarm in diesem Plan (offen, ADR 0012). Hilfsabfrage (Doku, kein Dienst): Archivdateien ohne `imports`-Zeile.

## 8. Konfiguration

Konstanten in `config/pipeline.py` (ADR 0004 E2); Namen und Werte von mir vorgeschlagen:

| Konstante | Wert |
|---|---|
| `SD_INBOX_DIR` | `/data/sd_inbox` |
| `SD_ARCHIVE_DIR` | `/data/archive` |
| `SD_KNOWN_DIR` | `known` (unter der Inbox) |
| `SD_SUFFIX` | `.jsonl` |
| `SD_PARTIAL_SUFFIX` | `.part` |
| `SD_STABLE_S` | 10 |
| `SD_POLL_S` | 30 |
| `SD_READ_BLOCK_B` | 1 MiB |
| `SD_COPY_BLOCK` | 1000 |
| `SD_HASH_PREFIX_LEN` | 12 |
| `SD_STOP_TIMEOUT_S` | 8,0 |
| `SD_FATAL_RETRY_PAUSES_S` | (1, 2, 4, 8, 16) |
| `DB_RECONNECT_MIN_S` / `_MAX_S`, `DB_CONNECT_OPTIONS` | vorhanden |

Die Pfade müssen zu den Volumes in `compose.yaml` passen (ADR 0004 E2).

## 9. Compose und `tools/dev.py`

### 9.1 Dienst

```yaml
sd-importer:
  <<: *pipeline
  command: ["python", "-m", "pipeline.sd_import", "serve"]
  healthcheck: *healthcheck-metrics
  environment:
    <<: *pipeline-env
    RAW_DB_USER: ingestor
    RAW_DB_PASSWORD: ${RAW_DB_INGESTOR_PASSWORD:?in .env setzen}
  volumes:
    - ./data/sd_inbox:/data/sd_inbox
    - ./data/archive:/data/archive
```

Kein Host-Port. Das MQTT-Passwort braucht er nicht. Später für A3: `/Volumes:/media:ro` (bzw. ein Pfad aus `.env`) und `SD_IMPORTER_PORT`.

### 9.2 `sd-import`

`uv run tools/dev.py sd-import <pfad>…`:

1. Pfade prüfen (müssen existieren); je Pfad ein Mount `-v <abs>:/import/<n>:ro` (Ordner) bzw. der Ordner der Datei.
2. `docker compose --profile pipeline run --rm --no-deps <mounts> sd-importer python -m pipeline.sd_import import /import/<n>[/<datei>]…`
3. Exit-Code durchreichen.

Setzt laufende `db-raw` und `migrate` voraus (wie `up`); sonst Fehlermeldung mit Hinweis auf `up`. Windows: Laufwerkspfade (`E:\`) gibt `pathlib` an Docker weiter.

## 10. Rechte

| Statement | Recht | vorhanden (`006_grants.sql`) |
|---|---|---|
| `INSERT INTO imports … RETURNING import_id` | `INSERT` auf `imports`, `SELECT` (für `RETURNING` und Schritt 3) | ✅ (ADR 0003) |
| `COPY raw_messages` | `INSERT` auf `raw_messages` | ✅ |
| `SAVEPOINT`/`ROLLBACK TO` | keins | – |

**Keine neue Migration nötig.** Der Integrationstest „Rechte“ (11.3) prüft es.

## 11. Tests

### 11.1 Voraussetzung: `SdSink` in `picosim`

Nach `plan-simulator.md` (zurückgestellt bis zur Firmware, jetzt mit geratenem Format, ADR 0012 F): Jeder `SimPico` schreibt seine Pico-Datensätze zusätzlich als JSONL in einen Ordner, eine Datei je Boot (Vorschlag; per Option je Messreihe). Störungen aus `plan-simulator.md` §6 mit Weg SD: abgeschnittene letzte Zeile, NUL-Block am Ende (nach und ohne `\n`), ungültiges UTF-8, zweite, längere Kopie, Ende nur auf SD, Start verloren. Das Manifest bekommt die erwarteten Ergebnisse auch für SD-Zeilen und Importe (`complete`/`incomplete`, übersprungene Zeilen). Ausgabe nur in temporäre Ordner (`tmp_path`), nie nach `data/`.

### 11.2 Unit-Tests (`tests/unit/`)

| Test | prüft |
|---|---|
| `test_sd_lines.py` | Trennen, `\n` am Ende, Rest ohne `\n`, Leerzeilen, nur Leerraum, NUL-Block (eigene Zeile und an der letzten Zeile), CRLF, ungültiges UTF-8, `line_no` mit Lücken, `lines_total` |
| `test_sd_files.py` | Filter: `.jsonl`, `._x.jsonl`, `.DS_Store`, versteckte Ordner, `known/`, `*.part`, andere Endung; Stillstand mit Fake-Uhr |
| `test_sd_archive.py` | Pfad (Datum UTC, Präfix), atomar, `0444`, vorhandene Datei mit gleichem bzw. anderem Inhalt, `discard` |
| `test_sd_land.py` | mit Fake-Store: Halbieren bis zur Zeile, Ersatzzeile, Scheitern der Ersatzzeile, Reihenfolge erhalten |
| `test_sd_inbox.py` | Warteliste: doppelte Meldungen, nicht stabil → später, Ergebnis → löschen/`known/` mit Suffix |
| `test_sd_cli.py` | Pfadsammlung, Ausgabe, Exit-Codes |

### 11.3 Integrationstests (`tests/integration/`, Marker `integration`)

Fixtures: `raw_db` (vorhanden), `tmp_path` für Inbox und Archiv; Dienst als Subprozess über `tests/integration/services.py`.

| Test | Ablauf | erwartet |
|---|---|---|
| Rechte | `import_file` als `ingestor` | keine Rechtefehler |
| Anlanden | Datei aus `SdSink` | `imports` `landed`, `lines_total`, alle Zeilen mit `import_id`, `line_no`, `ts_received` = `imported_at`, `device_id` `NULL`; Archivdatei gleich der Quelle, `0444` |
| Leer | 0 Byte; nur Leerzeilen/NUL | `failed` „Datei leer“, archiviert; zweite 0-Byte-Datei → `known` |
| Bekannt | dieselbe Datei zweimal, auch unter anderem Namen | zweites Mal `known`, keine zweite Archivdatei |
| Gleichzeitig | CLI und Dienst auf dieselbe Datei (Barriere vor dem Commit) | eine `imports`-Zeile, einmal `known` |
| Absturz | Prozess nach dem Archivieren bzw. vor dem Commit beenden, neu starten | ein Import, Archivdatei wiederverwendet, `.tmp` leer |
| DB-Ausfall | DB während des Schreibens pausieren | danach genau ein Import, `pipeline_db_outages_total` = 1 |
| Inbox | Datei als `.part` kopieren, umbenennen; Datei langsam schreiben | erst nach Umbenennen bzw. Stillstand importiert, danach aus der Inbox gelöscht |
| Polling | Ereignisse abschalten (Observer nicht gestartet) | Datei im nächsten Scan importiert |
| Abschluss | `picosim` → `SdSink` → Importer → `processor` | `complete`/`incomplete` nach ADR 0009 D, `assert_db_matches_manifest` auch für SD |
| Stopp | SIGTERM während eines großen Imports | Exit 0, kein halber Import, Datei in der Inbox |

## 12. Umsetzung in Schritten

Jeder Schritt endet mit grünen Tests und `uv run tools/dev.py check`.

| Schritt | Inhalt | Prüfung |
|---|---|---|
| 1 | Konstanten, `lines.py`, `files.py`, `archive.py` | `test_sd_lines`, `test_sd_files`, `test_sd_archive` ✅ |
| 2 | `land.py`, `core.py` | `test_sd_land`; Integration: Rechte, Anlanden, Leer, Bekannt, Absturz (`test_sd_import.py`) ✅ |
| 3 | `cli.py`, `__main__.py`, `tools/dev.py sd-import` | `test_sd_cli` ✅; Hand über `dev.py`: offen (schreibt in die echte DB) |
| 4 | `inbox.py`, `service.py`, `metrics.py`, Logging | `test_sd_inbox`; Integration: Inbox, Polling, Gleichzeitig, DB-Ausfall, Stopp (`test_sd_service.py`) ✅ |
| 5 | `compose.yaml`, `prometheus.yml`, Dashboard | Dienst `healthy`, Metriken im Endpunkt, Scrape-Ziel `up` ✅; Panels: vier Stat-Panels ergänzt |
| 6 | `SdSink` in `picosim`, SD-Störungen, Manifest | `simulator/tests/test_sim_sd.py`; Integration: Abschluss (`test_sd_e2e.py`) ✅ |
| 7 | Doku: ADR 0012 auf „umgesetzt“, Markierungen aus 14 nachziehen, README (Import starten) | ✅ |
| 8 | Messung: 24-h-Datei (eigenes Szenario in `benchmarks/sd_import/measure.py`, 1 Pico, 1 Hz, 24 h → `SdSink`), Dauer Importer und `processor`, Transaktionsdauer (5.3) | ✅ Ergebnisse in ADR 0012 („Messung“): Import 2,6 s, Transaktion 2,5 s, `processor` 35 s |

## 13. Annahmen, die vor dem Betrieb geprüft werden

| Annahme | Prüfung |
|---|---|
| watchdog-Ereignisse kommen über den Bind-Mount unter OrbStack an | Hand, Schritt 5 (sonst greift das Polling; kein Fehler, nur Verzug) |
| der Container (UID 10001) darf in `data/sd_inbox` und `data/archive` schreiben, umbenennen, löschen, `chmod` | Schritt 5 unter OrbStack; unter Linux-Hosts ggf. Besitzer der Ordner setzen |
| fsync und `rename` sind über den Bind-Mount wirksam bzw. atomar | Absturztest im Container (Schritt 5) |
| `0444` bleibt auf dem Host erhalten und hindert borgmatic nicht am Lesen | Hand, Schritt 5 |
| eine Datei mit 86.000 Zeilen landet in deutlich unter 600 s | Messung, Schritt 8 |

## 14. Anpassungen anderer Dokumente

Markiert mit **(angepasst durch ADR 0012)**, bereits beim Schreiben dieses Plans:

- `architecture.md` §4.4 (SD-Importer) und §8 (`tools/dev.py sd-import`)
- ADR 0002 (`raw_messages.device_id`, `line_no`; `imports.archive_path`, `lines_total`, `failed`)
- ADR 0003 (D1 `failed`, D2 Status `failed`, offener Punkt SD-Importer)
- ADR 0005 (A Kurzlebige Läufe, B3 Metriken)

Mit der Umsetzung (Schritt 7): ADR 0004 D2 (Log-Ereignisse aus 7.2), `plan-simulator.md` (`SdSink`, §6 „Nullbytes am Dateiende“ nach D2), README.

## 15. Offene Fragen

Siehe ADR 0012, Offene Punkte. Für diesen Plan zusätzlich:

- CLI bei DB-Ausfall: 3 Versuche oder sofort Exit 1 (Vorschlag in 6)?
- Leere Unterordner in der Inbox nach dem Import löschen?

## 16. Umsetzung (2026-10-22)

Abweichungen vom Entwurf und Befunde:

- **Advisory-Sperre je Hash** (gegen ADR 0012, E2 „kein Advisory-Lock“): Der Test „Gleichzeitig“ fand einen Deadlock zwischen dem wartenden `INSERT` in `imports` und dem `COPY`, das beim Anlegen eines neuen Chunks von `raw_messages` eine Sperre auf `imports` braucht. `land_file` nimmt deshalb vor dem `INSERT` `pg_advisory_xact_lock(<16 Hex-Zeichen des Hashes>)`; Begründung in ADR 0012, E2.
- `import_file(conn, path, *, archive_root)` nimmt eine Verbindung statt einer Fabrik (3.1): Dienst und CLI verwalten Verbindung und Neuverbinden selbst, der Kern bleibt frei davon.
- `serve` hat Optionen `--inbox`, `--archive`, `--events/--no-events`, `--stable-s`, `--poll-s` mit den Konstanten aus 8 als Standard; `compose.yaml` ruft `serve` ohne Optionen. Die Integrationstests brauchen kurze Fristen und den Polling-Modus ohne Observer.
- CLI (4.3): eine direkt genannte Datei wird genommen, wie sie ist; der Filter aus D1 gilt für Ordner. Bei nicht erreichbarer DB 3 Versuche (offene Frage aus 15, so umgesetzt); Schema-, Rechte-, Programmfehler beenden den Lauf sofort mit Exit 1, die übrigen Dateien bleiben unversucht. Leere Unterordner der Inbox bleiben (15).
- Logging der CLI auf stderr über `setup_logging(sys.stderr)`.
- Beim Stopp während eines Imports wartet ein Wächter-Thread `SD_STOP_TIMEOUT_S` und bricht dann die laufende Abfrage ab (`cancel_safe`), wie beim `processor`; der Abbruch ist ein vorübergehender Fehler, die Datei bleibt in der Inbox, die Archivdatei wird beim nächsten Versuch wiederverwendet.
- `Stability` prüft ohne Abkürzung über das Alter der mtime: Finder und `cp -p` übernehmen die mtime von der Karte, eine halb kopierte Datei sähe damit alt aus.
- `SdSink` (11.1): eine Datei je Boot unter `<dev>/boot_<NNNN>.jsonl` (mit `sd_split="run"` zusätzlich `run_<NNNN>.jsonl`), Störungen `truncate_last_line`, `nul_tail` (nach oder ohne `\n`), `garbage_line`, `earlier_copy` (frühere, kürzere Kopie unter `earlier/`), gebunden an die Datei, die der Pico beim Aufruf schreibt. Manifest: `sd_files` mit erwartetem Ergebnis je Zeile, `lines_total`, übersprungenen Zeilen und Import-Status; `tests/integration/manifest_check.py` prüft es (`assert_sd_matches_manifest`; eine Zeile, deren Datensatz schon per MQTT ankam, muss `duplicate` sein). Szenarien `lost_end_then_sd`, `sd_power_loss`.
- Dashboard: vier Stat-Panels unter den vorhandenen SD-Panels (übersprungene Leerzeilen, Ersatzzeilen, `decode_note`, Importe je Status im Zeitraum).
- Offen: Handprüfung über `tools/dev.py sd-import` und mit einer Datei in `data/sd_inbox/` gegen den laufenden Stack (schreibt in die echte DB; Annahmen aus 13 zu watchdog über den Bind-Mount und Rechten des Containers damit noch ungeprüft).
