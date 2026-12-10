# Plan: Automatischer Abgleich MQTT ↔ SD (`evaluator`)

Stand: 2026-12-10 (Einstufung nach ADR 0013 C3, zweite Runde)
Status: umgesetzt (2026-12-10), Abweichungen in [Abschnitt 13](#13-umsetzung-2026-12-10); Entscheidungen in [ADR 0013](adr/0013-abgleich-mqtt-sd.md)
Basis: [ADR 0001](adr/0001-rohdaten-db.md) (Rollen, Bootstrap, Migrationen), [ADR 0004](adr/0004-logging.md) (D2, E2), [ADR 0005](adr/0005-metriken.md) B5, [ADR 0009](adr/0009-processor.md) (Abschluss der Importe), [ADR 0012](adr/0012-sd-importer.md), [`notebooks/mqtt_sd_vergleich.ipynb`](../notebooks/mqtt_sd_vergleich.ipynb) (Zellen 10, 11, 15)

## 1. Ziel

Der Dienst `evaluator` (`src/pipeline/evaluation/`) vergleicht alle 4 Stunden jeden Boot, dessen SD-Daten sich seit dem letzten Abgleich geändert haben, mit seinen MQTT-Kopien. Er schreibt eine Zusammenfassung in die Ergebnis-DB und die betroffenen Datensätze als Parquet nach `data/exports/`.

| Anforderung | Quelle |
|---|---|
| liest nur die Rohdaten-DB (Rolle `evaluator`), schreibt nur Ergebnis-DB und `data/exports/` | ADR 0013 A, architecture.md §4.5 |
| Abfrage alle 4 h und beim Start, keine Queue | ADR 0013 B |
| Einheit Boot, kumuliert über alle abgeschlossenen Importe | ADR 0013 C1, C2 |
| jeden Datensatz über `uptime_ms` und `sd_state` einstufen (erwartet / unsicher / nicht erwartet), ab `seq` 0 | ADR 0013 C3 (O2, U1) |
| Sollbereich `0 … n_data − 1` für Messdaten von Runs mit Ende, „auf keinem Weg“ | ADR 0013 C3 (O3) |
| neues Ergebnis bei neuem Datenstand, alte bleiben | ADR 0013 C4 |
| Zusammenfassung in der DB, Details als Parquet | ADR 0013 D |
| Metriken B5, Logging D2, geordnetes Beenden | ADR 0005, ADR 0004 |

**Nicht Teil dieses Plans:** die erste Auswertung je Run (§4.5, nur MQTT), Zeitkorrektur, `evaluations`/`run_results`, ein Grafana-Auslöser für den Abgleich.

## 2. Entscheidungen

Alle in ADR 0013 (Überblick); die Buchstaben dort (A … E) verwendet der Rest des Plans. Vorschläge von mir sind als solche markiert.

## 3. Modulschnitt (Vorschlag)

### 3.1 `src/pipeline/evaluation/`

Vorhanden und unverändert: `sessions.py`, `fnu.py`, `figures.py` (für Notebooks).

| Datei | Inhalt |
|---|---|
| `__main__.py` | typer-App: `serve` (Dienst, Standard) und `once` (ein Durchlauf, dann Ende; für Hand und Tests). `setup_logging()`, Settings, nur `serve` startet `start_metrics_server()` |
| `service.py` | Schleife: Durchlauf, dann bis `EVAL_INTERVAL_S` warten oder bei SIGTERM enden |
| `analyses/source_comparison/pending.py` | welche Boots einen neuen Datenstand haben (4.1) |
| `analyses/source_comparison/load.py` | Datensätze, Telemetrie-Zustände und `n_data` eines Boots aus der Rohdaten-DB (4.2) |
| `analyses/source_comparison/card.py` | reine Funktionen: Kartenfenster aus den Snapshots, Einstufung je Datensatz (`pandas.merge_asof` rückwärts und vorwärts über `uptime_ms`), Rückfall ohne Telemetrie (4.3) |
| `analyses/source_comparison/compare.py` | reine pandas-Funktionen, übernommen aus dem Notebook: `compare()`, `differences()`, Zusammenfassung je Tabelle und Scope (4.3) |
| `analyses/source_comparison/store.py` | Parquet schreiben, Zusammenfassung in einer Transaktion (4.4) |
| `analyses/source_comparison/__init__.py` | `ANALYSIS_VERSION` (eigene Nummer, bei jeder Änderung der Logik erhöht); `analysis_version` = sie + `pipeline_version()` aus `common/version.py` (Git-Stand), Vorschlag |
| `metrics.py` | B5 mit Label `analysis` |

`compare.py` kennt keine DB. Das Notebook kann es später importieren statt eigene Funktionen zu haben.

### 3.2 Außerhalb des Pakets

| Ort | Änderung |
|---|---|
| `db/results/bootstrap.sql` | neu: Rollen `migrator`, `evaluator`, `grafana_ro`, `migrator` als DB-Owner (wie `db/raw/bootstrap.sql`) |
| `db/results/migrations/001_source_comparison.sql` | Tabellen aus 5, Rechte |
| `src/pipeline/migrate/__init__.py` | `MigrateResultsDbSettings.role_passwords()` für die Rollen der Ergebnis-DB |
| `compose.yaml` | `migrate` läuft für `raw` **und** `results` (zweiter Befehl oder zweiter Dienst `migrate-results`, Vorschlag: zweiter Dienst); Dienst `evaluator`; neue Passwörter in `.env` |
| `infra/prometheus/prometheus.yml` | Scrape-Ziel `evaluator` |
| `infra/grafana/provisioning/datasources/` | Datenquelle Ergebnis-DB mit `grafana_ro`, falls noch nicht vorhanden |
| `infra/grafana/dashboards/` | Panels „Abgleich MQTT ↔ SD“ (7) |
| `tools/dev.py` | `evaluate` → `docker compose run --rm evaluator python -m pipeline.evaluation once` |

## 4. Ablauf eines Durchlaufs

### 4.1 Offene Boots finden

1. Aus der Ergebnis-DB: alle `import_ids`, die in einem Ergebnis der aktuellen `analysis_version` vorkommen.
2. Aus der Rohdaten-DB: abgeschlossene Importe (`status IN ('complete', 'incomplete')`), die dort fehlen.
3. Für diese Importe die Boots: `raw_messages` (`import_id = ANY(…)`, zusätzlich `ts_received = imports.imported_at`, damit TimescaleDB nur die passenden Chunks liest) ⨝ `raw_processing` → `DISTINCT device_id, boot_id`, ohne `boot_id IS NULL`.
4. Je Boot den vollständigen Datenstand: alle abgeschlossenen `import_id`s mit Zeilen dieses Boots (wie 3, aber gefiltert auf den Boot).

Gibt es für `(device_id, boot_id, analysis_version, import_ids)` schon ein Ergebnis, entfällt der Boot. Ein Boot ist eine Einheit: Scheitert er, geht es mit dem nächsten weiter.

Bei einer neuen `analysis_version` sind alle Boots offen. Der Durchlauf arbeitet sie nacheinander ab; bei vielen Boots dauert der erste Durchlauf länger (Messung, Schritt 7).

### 4.2 Laden (je Boot)

1. **Runs des Boots** aus `runs` (`device_id`, `boot_id`), mit Zeitraum für den Chunk-Filter.
2. **Telemetrie-Zustände:** `seq`, `uptime_ms`, `sd_state` aller `telemetry`-Zeilen des Boots, beide Quellen, je `seq` einmal (bei beiden Kopien gleich, sonst ist es eine Abweichung und die MQTT-Kopie gilt; Vorschlag).
3. **Datensätze** beider Quellen je Tabelle für den ganzen Boot (ab `seq` 0, U1), gefiltert nach `device_id`, `boot_id` bzw. den Runs des Boots und dem Zeitraum des Boots (`ts_device`, damit nur die betroffenen Chunks gelesen werden). Mit `uptime_ms`.
4. **`n_data`** der Runs des Boots aus `runs` (`NULL` ohne Ende).
5. **`runs`, `boots`:** Vorhandensein je Quelle aus `raw_processing` (`kind`, `source`, `result` ∈ {`ok`, `superseded`}).
6. **Rückfall** (keine Telemetrie im Boot): `min(seq)`, `max(seq)` der SD-Kopien je Scope wie in der ersten Runde von C3; im Ergebnis `card_basis = 'seq_range'`.

### 4.3 Vergleichen

Wie im Notebook (Zelle 10), je Tabelle:

- Schlüssel: `KEYS` aus dem Notebook, ergänzt um `command_acks`: `["boot_id", "seq"]`
- Outer-Join MQTT ⨝ SD mit `indicator` → `side` ∈ {`beide`, `nur MQTT`, `nur SD`}
- Wertevergleich nur für `beide`, ohne `source` und `ts_received`; zwei leere Werte gelten als gleich
- **Einstufung** (`card.py`, ADR 0013 C3): je Datensatz der Snapshot davor und danach über `uptime_ms`; `nur MQTT` wird `erwartet`, `unsicher` oder `nicht erwartet`; `nur SD` in einer Zeit `nicht erwartet` zählt als Auffälligkeit
- **Sollbereich** (O3): je Run mit `n_data` die `seq`s aus `0 … n_data − 1`, die in `measurements` auf keinem Weg vorliegen; `seq`s ≥ `n_data` als Auffälligkeit
- Die Prüfung „Schlüssel je Quelle eindeutig“ aus dem Notebook bleibt als Assertion; sie kann wegen der Unique-Keys nicht scheitern. Scheitert sie doch, ist der Boot `error`.

### 4.4 Speichern

1. Parquet schreiben (Detailzeilen, Abschnitt 6) in eine temporäre Datei unter `data/exports/abgleich/…`, fsync, atomar umbenennen.
2. In **einer** Transaktion der Ergebnis-DB: `source_comparisons`-Zeile und alle `source_comparison_tables`-Zeilen.
3. Scheitert die Transaktion, bleibt die Parquet-Datei verwaist; der nächste Durchlauf schreibt eine neue mit neuer `comparison_id`. Verwaiste Dateien sind harmlos (wie verwaiste Archivdateien, ADR 0012 C3).

Damit der Dateiname die `comparison_id` tragen kann, wird sie vor dem Schreiben aus der Sequenz geholt (`nextval`), Vorschlag.

## 5. Schema der Ergebnis-DB (Vorschlag)

```sql
CREATE TABLE source_comparisons (
    comparison_id    bigint PRIMARY KEY,              -- aus Sequenz, vor dem Parquet (4.4)
    device_id        text NOT NULL,
    boot_id          integer NOT NULL CHECK (boot_id >= 0),
    import_ids       bigint[] NOT NULL,               -- Datenstand, sortiert (ADR 0013 C4)
    analysis_version text NOT NULL,
    params           jsonb NOT NULL,                  -- z. B. ausgenommene Spalten, Tabellenliste
    compared_at      timestamptz NOT NULL DEFAULT now(),
    detail_path      text NULL,                       -- relativ zu data/exports/, NULL ohne Detailzeilen
    card_basis       text NOT NULL CHECK (card_basis IN ('sd_state', 'seq_range')),  -- C3 oder Rückfall
    UNIQUE (device_id, boot_id, analysis_version, import_ids)
);

CREATE TABLE source_comparison_tables (
    comparison_id bigint NOT NULL REFERENCES source_comparisons,
    table_name    text NOT NULL,
    run_id        integer NULL,                       -- nur für measurements/tcs_captures
    kind          text NULL,                          -- nur für Tabellen mit Boot-Scope
    n_both        integer NOT NULL,
    n_mqtt_only_expected  integer NOT NULL,           -- Verlust auf der Karte
    n_mqtt_only_uncertain integer NOT NULL,           -- Übergang, ~60 s um einen Wechsel
    n_mqtt_only_no_card   integer NOT NULL,           -- Karte fehlte, kein Befund
    n_sd_only     integer NOT NULL,
    n_sd_only_no_card     integer NOT NULL,           -- Auffälligkeit: sd_state passt nicht
    n_differing   integer NOT NULL,
    n_data        integer NULL,                       -- nur measurements, Run mit Ende
    n_missing_both integer NULL,                      -- auf keinem Weg (O3)
    differing_columns jsonb NOT NULL DEFAULT '{}',    -- {"spalte": anzahl}
    UNIQUE NULLS NOT DISTINCT (comparison_id, table_name, run_id, kind)
);
```

Dazu eine View `source_comparison_latest` (neuestes Ergebnis je Boot und Version) für Grafana. Rechte: `evaluator` `INSERT`/`SELECT`, `grafana_ro` `SELECT`.

## 6. Parquet-Details (Vorschlag)

`data/exports/abgleich/<device_id>/boot_<boot_id>/<comparison_id>.parquet`, Spalten:

| Spalte | Inhalt |
|---|---|
| `table_name`, `run_id`, `boot_id`, `seq`, `capture_idx` | Schlüssel (`capture_idx` nur bei `tcs_captures`) |
| `side` | `nur MQTT`, `nur SD`, `abweichend`, `auf keinem Weg` |
| `card` | Einstufung `erwartet`, `unsicher`, `nicht erwartet` (bei `auf keinem Weg` leer) |
| `uptime_ms` | aus der vorhandenen Kopie |
| `ts_device` | aus der vorhandenen Kopie |
| `columns` | Liste der abweichenden Spalten (nur `abweichend`) |
| `mqtt`, `sd` | Werte der Zeile als JSON-Text, um je Tabelle verschiedene Spalten in einer Datei zu halten |

Keine Detailzeilen → keine Datei, `detail_path` `NULL`. Die Datei wird nach dem Schreiben auf `0444` gesetzt.

## 7. Metriken, Logging, Dashboard

**Metriken** (ADR 0005 B5, angepasst):

| Metrik | Typ | Labels |
|---|---|---|
| `pipeline_evaluation_runs_total` | Counter | `analysis`, `result` (`ok`, `error`) |
| `pipeline_evaluation_duration_seconds` | Histogram (1 s … 30 min) | `analysis` |
| `pipeline_evaluation_pending` | Gauge | `analysis` |
| `pipeline_evaluation_last_cycle_timestamp_seconds` | Gauge | – (Vorschlag: zeigt, dass der 4-h-Takt läuft) |

**Logging** (ADR 0004 D2, angepasst): Durchlauf begonnen/fertig (INFO, Anzahl Boots), Boot abgeglichen (INFO, `device_id`, `boot_id`, Zahlen), Boot gescheitert (ERROR, mit Traceback).

**Dashboard** (Vorschlag: neues Dashboard „Abgleich MQTT ↔ SD“): Tabelle je Boot mit den vier Zahlen, Ampel bei `nur SD` > 0 bzw. `abweichend` > 0; Stat-Panel `pending` und letzter Durchlauf. **Alarm** (Vorschlag): letzter Durchlauf älter als 9 h.

## 8. Konfiguration

Konstanten in `config/pipeline.py`, Namen von mir vorgeschlagen:

| Konstante | Wert |
|---|---|
| `EVAL_INTERVAL_S` | 14400 (ADR 0013 B) |
| `EVAL_EXPORT_DIR` | `/data/exports` |
| `EVAL_COMPARISON_SUBDIR` | `abgleich` |
| `EVAL_STOP_TIMEOUT_S` | 30 (ein Boot wird zu Ende gerechnet oder verworfen) |
| `DB_RECONNECT_MIN_S` / `_MAX_S` | vorhanden |

## 9. Tests

**Unit** (`tests/unit/test_comparison_*.py`): `compare()`/`differences()` mit kleinen DataFrames (beide, nur MQTT, nur SD, abweichend, beide leer); Einstufung (`card.py`: beide Snapshots gleich, Wechsel, nur einer, `DEGRADED`, keine Telemetrie → Rückfall); Sollbereich mit und ohne `n_data`; Parquet-Inhalt; Datenstand-Vergleich (sortierte `import_ids`).

**Integration** (`tests/integration/`, testcontainers, beide DBs):

| Test | Prüft |
|---|---|
| Ablauf | `picosim` mit `--sd-dir`, Importer, `processor`, dann `evaluator once`: Zahlen stimmen mit dem Manifest |
| Lücke | Szenario mit verlorenen MQTT-Nachrichten → `nur SD`; mit fehlender SD-Zeile in der Mitte → `nur MQTT` |
| Kartenentnahme | Telemetrie wechselt auf `DISCONNECTED`, MQTT läuft weiter, danach Neustart → `nicht erwartet`, kein Verlust (C3) |
| Puffer beim Neustart | letzte SD-Zeilen eines Boots fehlen, Karte `CONNECTED` → `erwartet` |
| Karte erst im Boot gesteckt | Anfang `DISCONNECTED` → `nicht erwartet` (U1) |
| Auf keinem Weg | `seq` fehlt auf beiden Wegen, Run mit Ende → `n_missing_both` (O3) |
| Zweiter Import | zweite Datei desselben Boots → neues Ergebnis mit beiden `import_ids`, altes bleibt |
| Idempotenz | zweites `once` ohne neuen Import schreibt nichts |
| Rechte | `evaluator` kann in der Rohdaten-DB nur lesen (außer `clock_corrections`) |

## 10. Umsetzung in Schritten

Jeder Schritt endet mit grünen Tests und `uv run tools/dev.py check`.

| Schritt | Inhalt | Prüfung |
|---|---|---|
| 1 | `db/results/bootstrap.sql`, Migration 001, `migrate results`, Compose | `migrate` für beide DBs grün; Tabellen und Rechte vorhanden |
| 2 | `compare.py` aus dem Notebook | Unit-Tests |
| 3 | `pending.py`, `load.py`, `card.py` | Unit: Einstufung; Integration: offene Boots, Laden |
| 4 | `store.py`, `once` | Integration: Ablauf, Zweiter Import, Idempotenz |
| 5 | `service.py`, Metriken, Logging, Dienst in Compose, Scrape-Ziel | Dienst `healthy`, Metriken im Endpunkt |
| 6 | Datenquelle und Dashboard | Hand gegen den laufenden Stack |
| 7 | Messung: erster Durchlauf über alle vorhandenen Boots; Vergleich mit dem Befund im Notebook (02.12.2026) | Zahlen gleich wie im Notebook; Boot 34 seq 21 als `erwartet`, Daten nach 18:12 als `nicht erwartet` oder `unsicher` |
| 8 | Doku: ADR 0013 auf „umgesetzt“, ADR 0004/0005 nachziehen, README | – |

## 11. Annahmen, die vor dem Betrieb geprüft werden

| Annahme | Prüfung |
|---|---|
| Der Filter `ts_received = imported_at` reicht, damit Schritt 4.1.3 nur die Chunks des Imports liest | `EXPLAIN` in Schritt 3 |
| Ein Boot passt in den Arbeitsspeicher (24 h bei 1 Hz, §4.5) | Messung, Schritt 7 |
| Der Container (UID 10001) darf in `data/exports` schreiben und `chmod` setzen | Schritt 5 |
| `boot_id` ist in `raw_processing` für alle SD-Zeilen mit Pico-Header gesetzt | Schritt 3 |
| `sd_state` wechselt beim Ziehen der Karte innerhalb eines Telemetrie-Takts | Befund im Notebook (Karte ab 18:12 weg), Schritt 7 |

## 12. Offene Fragen

Siehe ADR 0013, Offene Punkte. Für diesen Plan zusätzlich:

- `migrate` für die Ergebnis-DB als zweiter Dienst oder als zweiter Befehl im selben Dienst?
- Soll das Notebook auf `compare.py` umgestellt werden (eine Quelle der Logik) oder unabhängig bleiben (zweite Rechnung als Gegenprobe)?
- Ein Grafana-Knopf „jetzt abgleichen“ (Muster ADR 0011) statt nur `tools/dev.py evaluate`?

## 13. Umsetzung (2026-12-10)

Schritte 1–6 und 8 umgesetzt; Schritt 7 (Messung, Vergleich mit dem Notebook-Befund) und
die Prüfung im laufenden Stack stehen aus. Abweichungen vom Plan:

| Punkt | Plan | Umsetzung | Grund |
|---|---|---|---|
| Version | `analysis_version` = Version + Git | zwei Spalten: `analysis_version` (`ANALYSIS_VERSION`, von Hand erhöht) und `pipeline_version` | Sonst gliche jeder neue Commit alle Boots neu ab. |
| Gescheiterte Boots | Boot `error`, nächster Durchlauf | Zeile mit `status = 'error'` und `error` in `source_comparisons`; `pending` nimmt Boots, deren letztes Ergebnis `error` ist, wieder auf | Ein Import kann über einen anderen Boot schon als gesehen gelten; ohne die Zeile würde der gescheiterte Boot nie wiederholt. Grafana sieht den Fehler. |
| Datenstand (4.1) | je Boot alle Importe aus der Rohdaten-DB | alter Stand aus der Ergebnis-DB ∪ neue Importe | Importe ändern sich nie; so wird nur in neuen Importen gesucht, nie über alle SD-Zeilen. |
| Laden (4.2) | Filter auf den Zeitraum des Boots (`ts_device`) | über die Primärschlüssel: `(device_id, run_id)` mit den Runs des Boots, sonst `(device_id, boot_id)`; alle Abfragen in einer Transaktion `REPEATABLE READ, READ ONLY` | Der Zeitraum eines Boots ist vor dem Laden nicht bekannt; die Schlüssel greifen je Chunk. Bei sehr vielen Chunks prüfen (11). |
| `runs`, `boots` | Vorhandensein aus `raw_processing` | dazu `uptime_ms` aus `payload ->> 'up'` | Für die Einstufung (C3) nötig; nur gültige Zeilen (`ok`, `superseded`). |
| Schema (5) | Spalte `kind` | entfällt; `table_name` bestimmt den Typ. Dazu `n_beyond_n_data`, `pipeline_version`, `status`, `error`; Views `source_comparison_latest` und `source_comparison_totals` | |
| Werte (6) | `side`/`card` deutsch | Codes `both`, `mqtt_only`, `sd_only`, `differing`, `missing_both` bzw. `expected`, `uncertain`, `no_card` | Wie die übrigen Werte in der DB (`complete`, `landed`); deutsch nur in Grafana. |
| `migrate` (12, offen) | zweiter Dienst oder Befehl | zweiter Dienst `migrate-results`; `tools/dev.py migrate` ruft beide | Gleiches Muster wie `migrate`, eigener Exit-Status. |
| Grafana | Datenquelle Ergebnis-DB, falls nötig | bestehende Datenquelle „Ergebnisse“ nutzt jetzt `grafana_ro` statt des Superusers | Rolle gibt es jetzt. |
| `EVAL_STOP_TIMEOUT_S` | 30 s | entfällt; der Stopp wird zwischen zwei Boots geprüft | Ein Boot dauert unter einer Sekunde (Tests). |
| `pipeline_evaluation_last_cycle_timestamp_seconds` | – | vor dem ersten Durchlauf der Startzeitpunkt | Sonst feuerte der Alarm, solange ein langer erster Durchlauf läuft. |
| Tests | – | Hilfen zum Anlanden aus `test_processing_imports.py` nach `tests/integration/landing.py` verschoben | Gemeinsam mit `test_source_comparison.py`. |

**Neue Umgebungsvariablen** in `.env` (Vorlage `.env.example`): `RESULTS_DB_MIGRATOR_PASSWORD`,
`RESULTS_DB_EVALUATOR_PASSWORD`, `RESULTS_DB_GRAFANA_RO_PASSWORD`. Ohne sie startet
`docker compose` nicht.

