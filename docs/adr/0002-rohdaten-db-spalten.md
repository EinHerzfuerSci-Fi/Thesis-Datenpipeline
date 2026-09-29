# ADR 0002: Spalten der Rohdaten-Datenbank

Stand: 2026-09-29
Status: angenommen (`logs`, `commands`, `command_acks` und Teile von `runs` warten auf das Nachrichtenschema)

Baut auf [ADR 0001](0001-rohdaten-db.md) auf und legt die Spalten aller Tabellen der Rohdaten-DB fest. Grundlage ist das Nachrichtenschema [`schemas/v1/`](../../schemas/v1/). Wo das Schema noch nicht zu den Entscheidungen passt, stehen die nötigen Änderungen im Abschnitt [Nötige Schemaänderungen](#nötige-schemaänderungen).

## Überblick

| Tabelle | Quelle (`k`) | Art | Status |
|---|---|---|---|
| `raw_messages` | alle | Hypertable (`ts_received`) | festgelegt |
| `measurements` | `data` | Hypertable (`ts_device`) | festgelegt |
| `tcs_captures` | `data.m.tcs3448[]` | Hypertable (`ts_device`) | festgelegt |
| `telemetry` | `tele` | Hypertable (`ts_device`) | festgelegt |
| `alerts` | `alert` | normal | festgelegt |
| `errors` | `err` | normal | festgelegt |
| `logs` | `log` | normal | vorläufig, Typ fehlt im Schema |
| `commands`, `command_acks` | `cmd`, `ack` | normal | vorläufig, Typen fehlen im Schema |
| `boots` | `info` | normal | festgelegt |
| `devices` | – | normal | festgelegt |
| `runs` | Beginn/Ende der Messreihe | normal | vorläufig, Typen fehlen im Schema |
| `run_events` | – | normal | festgelegt |
| `sessions` | `session` | normal | festgelegt |
| `run_tags` | – | normal | festgelegt |
| `annotations` | `annotation` | normal | festgelegt |
| `imports` | – | normal | festgelegt |
| `clock_corrections` | – | normal | festgelegt |

`sync_events` aus ADR 0001 entfällt. Die Synchronisationsdaten kommen aus `tele.ntp` (siehe [Zeit](#zeit)).

## Grundregeln

| Regel | Entscheidung | Verworfen |
|---|---|---|
| `device_id` | `text`, Flash-Unique-ID als 16 Hex-Zeichen, identisch mit `dev` und dem Topic | Ersatzschlüssel `smallint`: spart Platz, lesbare Namen aber nur per Join, und der Ingestor muss nachschlagen |
| Verweis auf Messreihen | natürlicher Schlüssel `(device_id, run_id)`, `run_id` ist `integer` vom Pico | `run_id` als Text: lesbarer, aber größer. Ersatzschlüssel `runs.id`: einspaltiger FK, der Ingestor muss aber für jede Nachricht auflösen, und die Rohdaten sind nicht selbsterklärend |
| Zahltypen | pro Spalte passend: Gleitkommawerte `double precision`, Zähler und Rohcounts `integer` | nur `real`: halber Speicher, aber Rundungsartefakte in pandas |
| Messwerte | wie vom Sensor geliefert. DHT22 und DS18B20 liefern physikalische Werte, TCS3448 Rohcounts. Umrechnung der Rohcounts in der Auswertung. | physikalische Werte für alles: Kalibrierfehler auf dem Pico wären nicht korrigierbar |
| Telemetrie | physikalisch (so liefert es das Schema) | – |
| Wertelisten | `text` + `CHECK` (ADR 0001, B4) | – |
| Firmware-Version | nur in `boots`, weil sie sich innerhalb eines Boots nicht ändert. Das Original bleibt in `raw_messages`. | pro Zeile: redundant |
| Einheiten | im Spaltennamen (`_c`, `_ms`, `_b`, `_v`, `_dbm`) | – |

## Kopfspalten

Alle Datentabellen (`measurements`, `tcs_captures`, `telemetry`, `alerts`, `errors`, `logs`) tragen diese Spalten:

| Spalte | Typ | Schema | Inhalt |
|---|---|---|---|
| `device_id` | `text`, `CHECK (device_id ~ '^[0-9a-f]{16}$')` | `dev` | |
| `boot_id` | `integer` | `boot` | Neustart-Zähler |
| `run_id` | `integer` | `run_id` (neu) | in `measurements`/`tcs_captures` NOT NULL, sonst nullable |
| `seq` | `integer` | `seq` | Zähler pro Typ, 2³¹ reicht bei 10 Hz für ca. 6,8 Jahre |
| `source` | `text`, `CHECK (source in ('mqtt','sd'))` | – | Übertragungsweg |
| `ts_device` | `timestamptz` | aus `ts` | beste bekannte Zeit, Zeitspalte der Hypertables |
| `ts_device_reported` | `timestamptz`, nullable | `ts` | Original, `NULL` solange nicht synchronisiert |
| `ts_quality` | `text`, `CHECK (… in ('synced','estimated'))` | – | `synced`, wenn `ts` gesetzt ist |
| `uptime_ms` | `bigint` | `up` × 1000 | `integer` wäre nach ca. 24 Tagen voll |
| `ts_received` | `timestamptz` | – | Empfang (MQTT) bzw. Import-Zeitpunkt (SD) |

**Unique-Keys:**

| Tabelle | Key |
|---|---|
| `measurements` | `(device_id, run_id, seq, source, ts_device)` |
| `tcs_captures` | `(device_id, run_id, seq, capture_idx, source, ts_device)` |
| `telemetry`, `alerts`, `errors`, `logs` | `(device_id, boot_id, seq, source, ts_device)` |

**Fremdschlüssel:** `(device_id, boot_id)` → `boots`, `(device_id, run_id)` → `runs` (greift nur, wenn `run_id` gesetzt ist).

## Zeit

Das Schema liefert `ts` in **ganzen Unix-Sekunden** (null, solange nicht synchronisiert) und `up` in Sekunden mit ms-Auflösung. Ein eigener Sync-Typ existiert nicht; die Synchronisation steht in `tele.ntp` (`last_up`, `last_corr`).

**Beim Ingest:**
- `ts_device_reported` = `ts`
- `ts_device` = `ts`, sekundengenau; bei `ts` = null eine Schätzung aus `ts_received` bzw. dem Import-Zeitpunkt, zurückgerechnet über `up`
- `uptime_ms` = `round(up · 1000)`, verlustfrei

**Im Korrekturmodell (Auswertung):**
- Zwischen zwei Synchronisationen gilt `Wall-Clock = up + C` mit festem C.
- Jeder Datensatz mit `ts` grenzt C ein: `ts − up ≤ C < ts + 1 − up`. Nach wenigen Sekunden ist C auf wenige ms bestimmt.
- Die Grenzen der Abschnitte liefert `telemetry.ntp_last_up_ms` exakt, den Drift `ntp_last_corr_ms`.
- Das Ergebnis steht versioniert in der Ergebnis-DB, eine Kopie in `clock_corrections`. Die View liefert die ms-genaue Zeit.

| Variante | Tradeoff |
|---|---|
| **Aus dem Schema berechnen** ✅ | Keine Schemaänderung. ms-Genauigkeit gibt es aber erst nach der Auswertung, Grafana zeigt vorher Sekundenstufen. RTT und fehlgeschlagene Synchronisationen fehlen, und bei mehreren Synchronisationen innerhalb von 60 s sieht man nur die letzte. |
| Schema erweitern (`ts` in ms, Typ `sync`) | ms-Zeit schon beim Ingest, vollständige Sync-Historie. Erfordert Änderungen an Firmware und Schema. |

## Datentabellen

### `raw_messages`

Hypertable auf `ts_received`, PK `(id, ts_received)`.

| Spalte | Typ | Inhalt |
|---|---|---|
| `id` | `bigint generated always as identity` | |
| `ts_received` | `timestamptz` | Zeitspalte |
| `source` | `text` + `CHECK` | `mqtt` / `sd` |
| `topic` | `text`, nullable | nur MQTT |
| `device_id` | `text`, nullable | aus Topic bzw. Inhalt, fehlt bei unlesbaren Nachrichten |
| `import_id` | `bigint`, nullable, FK `imports` | nur SD |
| `line_no` | `integer`, nullable | Zeilennummer in der SD-Datei |
| `mqtt_dup` | `boolean`, nullable | DUP-Flag des Brokers |
| `payload` | `text` | Original |
| `parse_error` | `text`, nullable | `NULL` = erfolgreich geparst |

**`payload` als `text`:**

| Variante | Tradeoff |
|---|---|
| **`text`** ✅ | Lesbar und exakt. Kann aber weder ungültiges UTF-8 noch NUL-Bytes speichern. |
| `bytea` | Byte für Byte exakt, zum Lesen ist `convert_from()` nötig. |
| `jsonb` | Direkt abfragbar. Normalisiert die Daten und kann ungültiges JSON nicht speichern, also genau die Fälle, für die die Tabelle da ist. |

**Ungültige Bytes** (z. B. Nullbytes am Ende einer SD-Datei nach einem Stromausfall): Sie werden ersetzt bzw. entfernt, und `parse_error` erhält einen Vermerk. Bei SD-Dateien liegt das Original im Dateiarchiv. Bei MQTT gehen die Originalbytes in diesem seltenen Fall verloren. Verworfen: solche Zeilen gar nicht speichern und nur zählen.

### `measurements`

Ein Messzyklus (`k = data`). DHT22 und DS18B20 als Spalten, der TCS3448 in `tcs_captures`.

| Spalte | Typ | Schema |
|---|---|---|
| Kopfspalten | | |
| `dht22_t_c` | `double precision`, nullable | `m.dht22.t` |
| `dht22_rh` | `double precision`, nullable, `CHECK (dht22_rh between 0 and 1)` | `m.dht22.rh`, Anteil, nicht Prozent |
| `ds18b20_t_c` | `double precision`, nullable, `CHECK (ds18b20_t_c between -55 and 125)` | Wert in `m.ds18b20` |

- `NULL` = Sensor hat nicht geantwortet.
- Pro Pico gibt es genau einen DS18B20. Seine ROM-ID steht in `boots.ds18b20_rom` statt in jeder Zeile. Der Ingestor prüft, dass der Schlüssel in `m.ds18b20` dazu passt.
- 85.0 °C (Einschaltwert des DS18B20) wird unverändert gespeichert. Ihn als verdächtig zu markieren ist Sache der Auswertung.

### `tcs_captures`

Eine Zeile pro Messung des TCS3448 (`data.m.tcs3448[]`).

| Spalte | Typ | Schema |
|---|---|---|
| Kopfspalten | | |
| `capture_idx` | `smallint` | Position in der Liste |
| `ill` | `text`, `CHECK (ill in ('dark','nir','blue','vis'))` | `ill` |
| `led_nir`, `led_blue`, `led_vis` | `double precision`, `CHECK between 0 and 1` | `led.*`, PWM-Sollwert |
| `dt_ms` | `integer` | `dt`, Start relativ zu `up` des Datensatzes |
| `gain` | `smallint`, `CHECK between 0 and 12` | `gain` |
| `atime` | `smallint`, `CHECK between 0 and 255` | `atime` |
| `astep` | `integer`, `CHECK between 0 and 65534` | `astep` |
| `f1` … `f8`, `fz`, `fy`, `fxl`, `nir`, `vis` | `integer`, `CHECK between 0 and 65535` | `raw.*`. `smallint` reicht nicht, weil es nur bis 32767 geht. |
| `vis_2`, `vis_3` | `integer`, nullable | `raw.vis_2`, `raw.vis_3` |
| `sat` | `boolean` | `sat` |
| `lux`, `cct`, `cie_x`, `cie_y` | `double precision`, nullable | vom Pico berechnet |

| Variante | Tradeoff |
|---|---|
| **Untertabelle** ✅ | Funktioniert bei jeder Messreihenfolge; die ist konfigurierbar und nicht fest. Die Auswertung braucht einen Join. |
| Spalten pro Beleuchtung in `measurements` | Eine Tabelle, aber ca. 100 Spalten, und das geht nur, wenn jede Beleuchtung höchstens einmal pro Zyklus vorkommt. |
| `jsonb` | Einfach, aber gerade die Spektraldaten würden per JSON abgefragt. |

Zwischen zwei Hypertables ist kein FK möglich. Die Zuordnung zu `measurements` stellt der Ingestor sicher, indem er beide Tabellen in derselben Transaktion schreibt.

### `telemetry`

Gesundheits-Snapshot etwa alle 60 s (`k = tele`). `run_id` ist nullable, `seq` zählt pro Boot.

| Spalte | Typ | Schema |
|---|---|---|
| Kopfspalten | | |
| `mem_free_b` | `integer` | `sys.mem_free` |
| `cpu_temp_c` | `double precision` | `sys.cpu_temp` |
| `vsys_v` | `double precision`, nullable | `sys.vsys` |
| `wlan_rssi_dbm` | `smallint`, nullable | `wlan.rssi`, `NULL` ohne WLAN-Verbindung |
| `wlan_ssid` | `text`, nullable | `wlan.ssid` |
| `mqtt_state` | `text`, `CHECK (… in ('DISCONNECTED','CONNECTED','DEGRADED'))` | `mqtt.state` |
| `mqtt_reconnects` | `integer` | `mqtt.reconnects` |
| `mqtt_pub_ok` | `integer` | `mqtt.pub_ok` |
| `mqtt_pub_fail` | `integer` | `mqtt.pub_fail` |
| `sd_state` | `text`, `CHECK` wie `mqtt_state` | `sd.state` |
| `buf_fill`, `buf_cap` | `integer` | `buf.*` |
| `ntp_last_up_ms` | `bigint`, nullable | `ntp.last_up` × 1000, Grundlage des Korrekturmodells |
| `ntp_last_corr_ms` | `double precision`, nullable | `ntp.last_corr` × 1000 |

### `alerts`

Alarmwechsel vom Pico (`k = alert`), nur beim Übergang gesendet.

| Spalte | Typ | Schema |
|---|---|---|
| Kopfspalten | | |
| `alert_id` | `text`, `CHECK (alert_id in ('temp_high','temp_low','humidity_high'))` | `id` |
| `state` | `text`, `CHECK (state in ('raised','cleared'))` | `state` |
| `src` | `text` | `src` |
| `val` | `double precision`, nullable | `val` |
| `thr` | `double precision`, nullable | `thr`, `CHECK (val is null or thr is not null)` |
| `sev` | `text`, `CHECK (sev in ('warn','crit'))` | `sev` |
| `ref_seq` | `integer` | `ref_seq`, zeigt auf `measurements.seq` derselben Messreihe |

**Alarmierung:** Schwellwerte prüft der Pico, und Grafana alarmiert auf `alerts`. „Pico offline“ und Datenlücken erkennt nur die Pipeline: ausbleibende `telemetry` („No data“) bzw. Lücken in `measurements.seq`.

### `errors`

Fehler aus Firmware-Modulen (`k = err`), getrennt von `logs`.

| Spalte | Typ | Schema |
|---|---|---|
| Kopfspalten | | |
| `module` | `text` | `module` |
| `reason` | `text` | `reason` |
| `code` | `integer` | `code`, Bedeutung modulabhängig |
| `module_state` | `text`, nullable | `state`, umbenannt, damit es nicht mit `runs.state` verwechselt wird |

### `logs` (vorläufig)

Wartet auf den Typ `log` im Schema.

| Spalte | Typ |
|---|---|
| Kopfspalten | |
| `level` | `text`, `CHECK (level in ('debug','info','warning','error','critical'))` |
| `message` | `text` |
| `logger` | `text`, nullable |
| `context` | `jsonb`, nullable |

### `commands` und `command_acks` (vorläufig)

Warten auf die Typen `cmd` und `ack` im Schema. Zwei Tabellen, weil ein Befehl an `thesis/all/cmd` mehrere Acks erzeugt.

**`commands`**

| Spalte | Typ |
|---|---|
| `cmd_id` | `uuid` PK |
| `target_device_id` | `text`, nullable (`NULL` = alle) |
| `action` | `text` + `CHECK` |
| `params` | `jsonb` |
| `ts_sent` | `timestamptz` |
| `ts_received` | `timestamptz` |

**`command_acks`**

| Spalte | Typ |
|---|---|
| `cmd_id` | `uuid`, FK `commands` |
| `device_id` | `text` |
| `result` | `text` + `CHECK` |
| `message` | `text`, nullable |
| Zeitspalten | `ts_device`, `ts_device_reported`, `ts_quality`, `uptime_ms`, `ts_received` |

PK `(cmd_id, device_id)`.

## Metadaten

### `devices`

| Spalte | Typ | Inhalt |
|---|---|---|
| `device_id` | `text` PK, `CHECK` 16 Hex-Zeichen | |
| `hardware_rev` | `text`, nullable | von Hand gepflegt |
| `notes` | `text`, nullable | von Hand gepflegt |
| `first_seen` | `timestamptz` | beim automatischen Anlegen gesetzt |

Views: `last_seen` (`max(ts_received)`) und der Name aus dem letzten Boot (`boots.device_name`). Ein eigenes Namensfeld gibt es nicht. Verworfen: `devices.label` von Hand, oder beides mit Vorrang für das manuelle Feld.

### `boots`

Konfiguration eines Boots aus `info`. Kommt einmal pro Boot, retained, und nach einem Reconnect des Ingestors erneut. PK `(device_id, boot_id)`, FK `device_id` → `devices`.

| Spalte | Typ | Schema |
|---|---|---|
| `device_id`, `boot_id` | PK | `dev`, `boot` |
| `is_placeholder` | `boolean` | `true`, solange `info` fehlt |
| `fw` | `text`, nullable | `fw` |
| `device_name` | `text`, nullable | `sys.device_name` |
| `reset_cause` | `text`, nullable | `sys.reset_cause` |
| `sample_interval_ms` | `integer`, nullable | `sys.sample_interval_ms` |
| `has_ds18b20`, `has_dht22`, `has_tcs3448` | `boolean`, nullable | `sensors.*` |
| `ds18b20_rom` | `text`, nullable, `CHECK` 16 Hex-Zeichen | **neu im Schema** |
| `ds18b20_resolution_bits` | `smallint`, nullable, `CHECK between 9 and 12` | `ds18b20.resolution_bits` |
| `tcs_smux_mode` | `smallint`, nullable | `tcs3448.smux_mode` |
| `tcs_agc` | `boolean`, nullable | `tcs3448.agc` |
| `led_nir_peak_nm`, `led_nir_pin` | `smallint`, nullable | `leds[id=nir]` |
| `led_blue_peak_nm`, `led_blue_pin` | `smallint`, nullable | `leds[id=blue]` |
| `led_vis_peak_nm`, `led_vis_pin` | `smallint`, nullable | `leds[id=vis]`, `peak_nm` immer `NULL` |
| `capture_sequence` | `text[]`, nullable | `capture.sequence` |
| `capture_settle_ms`, `capture_on_ms` | `integer`, nullable | `capture.*` |
| `pio_hz` | `integer`, nullable | `pio.hz` |
| `pio_prog` | `text`, nullable | `pio.prog` |
| `pwm_hz` | `integer`, nullable | `pwm.hz` |
| `pwm_sync` | `boolean`, nullable | `pwm.sync` |
| `sd_total_b`, `sd_free_b` | `bigint`, nullable | `sd.*`, `NULL` ohne SD-Karte |
| `ts_device`, `ts_device_reported`, `ts_quality`, `uptime_ms`, `ts_received`, `source` | wie Kopfspalten, nullable | Zeitpunkt der `info`-Nachricht |

Die `info`-Spalten sind nullable, weil der Ingestor einen **Platzhalter** anlegt, wenn Daten vor `info` ankommen (analog zu `runs`).

| Entscheidung | Verworfen |
|---|---|
| Eigene Tabelle `boots`, `runs` verweist darauf | `info`-Felder in jede Messreihe kopieren: redundant, und Boot-Daten ohne Messreihe hätten keinen Platz |
| LEDs als feste Spalten, Reihenfolge als `text[]` (die LED-IDs sind fest) | Untertabelle `boot_leds`: flexibler, aber ein Join mehr. `jsonb`: nicht typisiert. |
| ROM-ID des DS18B20 in `info`/`boots` | ROM-ID in jeder Messwertzeile: bei genau einem Sensor redundant |

### `runs` (vorläufig)

Die Felder für Beginn und Ende setzen voraus, dass das Schema sie so liefert.

| Spalte | Typ | Inhalt |
|---|---|---|
| `device_id`, `run_id` | PK | `run_id` `integer` vom Pico |
| `boot_id` | `integer`, FK `(device_id, boot_id)` → `boots` | |
| `session_id` | `uuid`, nullable, FK `sessions` | |
| `is_placeholder` | `boolean` | Beginn noch nicht empfangen |
| `planned_duration_s` | `integer`, nullable | |
| `start_cmd_id`, `stop_cmd_id` | `uuid`, nullable | falls über die CLI gestartet bzw. gestoppt |
| `ts_start`, `ts_end` | `timestamptz`, nullable | Gerätezeit bei Beginn/Ende |
| `uptime_start_ms`, `uptime_end_ms` | `bigint`, nullable | |
| `state` | `text`, `CHECK (state in ('running','finished','aborted'))` | |
| `end_reason` | `text`, nullable, `CHECK (… in ('duration','manual','error','aborted'))` | |
| `records_reported` | `integer`, nullable | Anzahl laut Ende-Nachricht, für die Vollständigkeitsprüfung |
| `sd_imported_at` | `timestamptz`, nullable | |
| `notes` | `text`, nullable | |

### `run_events`

| Spalte | Typ |
|---|---|
| `id` | `bigint generated always as identity` PK |
| `device_id`, `run_id` | FK `runs` |
| `ts` | `timestamptz`, Zeitpunkt der Änderung in der Pipeline |
| `old_state`, `new_state` | `text` |
| `trigger` | `text`, `CHECK (trigger in ('run_start','run_end','timeout','sd_import','manual'))` |
| `detail` | `text`, nullable |

### `sessions`

| Spalte | Typ |
|---|---|
| `session_id` | `uuid` PK, von der CLI erzeugt |
| `title` | `text` |
| `description` | `text`, nullable |
| `setup` | `text`, nullable |
| `created_at` | `timestamptz` |
| `created_by` | `text`, nullable |

### `run_tags`

| Spalte | Typ |
|---|---|
| `device_id`, `run_id` | FK `runs` |
| `key` | `text` |
| `value` | `text` |

PK `(device_id, run_id, key)`: **ein Wert pro Schlüssel**. Verworfen: mehrere Werte pro Schlüssel mit PK inklusive `value`.

### `annotations`

| Spalte | Typ |
|---|---|
| `id` | `bigint generated always as identity` PK |
| `ts` | `timestamptz` |
| `text` | `text` |
| `device_id` | `text`, nullable, FK `devices` |
| `run_id` | `integer`, nullable, FK `(device_id, run_id)` → `runs` |
| `session_id` | `uuid`, nullable, FK `sessions` |

**Nur Zeitpunkt und Text.** Verworfen: Zeitbereich (`ts_end`) und Tags. Grafana könnte beides darstellen, das ist aber vorerst nicht nötig.

### `imports`

| Spalte | Typ |
|---|---|
| `import_id` | `bigint generated always as identity` PK |
| `file_hash` | `text` UNIQUE (SHA-256) |
| `file_name` | `text` |
| `archive_path` | `text` |
| `device_id` | `text`, nullable, aus dem Inhalt |
| `imported_at` | `timestamptz` |
| `status` | `text`, `CHECK (status in ('complete','incomplete','failed'))` |
| `lines_total`, `lines_ok`, `lines_error`, `lines_duplicate` | `integer` |

Eine SD-Datei entspricht einer Messreihe; `run_id` ergibt sich aus dem Inhalt. Dürfte eine Datei mehrere Messreihen enthalten, bräuchte es eine Zuordnungstabelle.

### `clock_corrections`

Kopie der Korrekturparameter aus der Ergebnis-DB, ein Abschnitt pro Zeitraum zwischen zwei Synchronisationen. Die View wendet pro Abschnitt die neueste `analysis_version` an.

| Spalte | Typ | Inhalt |
|---|---|---|
| `device_id`, `boot_id` | FK `boots` | |
| `up_from_ms`, `up_to_ms` | `bigint` | gültiger `uptime`-Bereich |
| `offset_ms` | `double precision` | C in `Wall-Clock = up + C` |
| `drift_ppm` | `double precision`, nullable | falls das Modell Drift schätzt |
| `uncertainty_ms` | `double precision` | Breite des Intervalls für C |
| `analysis_version` | `text` | |
| `computed_at` | `timestamptz` | |

PK `(device_id, boot_id, up_from_ms, analysis_version)`.

## Nötige Schemaänderungen

Das Schema `v1` passt an folgenden Stellen noch nicht zu den Entscheidungen:

| # | Änderung | Grund |
|---|---|---|
| 1 | `run_id` in `data`, optional in `alert`, `err`, `tele`, `log` | Messreihen setzt die Firmware |
| 2 | Beginn und Ende der Messreihe (z. B. Typen `run_start`/`run_end`) mit geplanter Dauer, `session_id`, `end_reason`, Anzahl Datensätze, ggf. `cmd_id` | `runs` |
| 3 | `seq` pro Typ statt gemeinsam pro Boot, bei `data` pro Messreihe; Beschreibung im Header anpassen („(dev, boot, seq) is the unique key“) | ADR 0001, `seq` |
| 4 | neuer Typ `log` | `logs` |
| 5 | neue Typen `cmd` und `ack` | `commands`, `command_acks` |
| 6 | ROM-ID des DS18B20 in `info` | `boots.ds18b20_rom` |
| 7 | neue Typen `session` und `annotation` (von der CLI über MQTT) | ADR 0001, B3 |

Falls die JSON-Dateien aus Pydantic-Modellen erzeugt werden, gehören die Änderungen in die Modelle.

## Offene Punkte

- Spalten von `logs`, `commands`, `command_acks` und die Beginn/Ende-Felder von `runs` nach der Schemaänderung endgültig festlegen
- Umrechnung der TCS3448-Rohcounts (Normierung auf Gain und Integrationszeit, Kalibrierung): Parameter voraussichtlich in der Ergebnis-DB, mit dem Entwurf der Ergebnis-DB klären
- Chunk-Intervalle (ADR 0001, D1)
