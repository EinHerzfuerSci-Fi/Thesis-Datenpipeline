# ADR 0002: Spalten der Rohdaten-Datenbank

Stand: 2026-09-29
Status: angenommen

Baut auf [ADR 0001](0001-rohdaten-db.md) auf und legt die Spalten aller Tabellen der Rohdaten-DB fest. Grundlage ist das Nachrichtenschema [`schemas/v2/`](../../schemas/v2/). Die Änderungen gegenüber `v1`, die für diese Entscheidungen nötig waren, stehen im Abschnitt [Schemaänderungen v1 → v2](#schemaänderungen-v1--v2).

## Überblick

| Tabelle | Quelle (`k`) | Art | Status |
|---|---|---|---|
| `raw_messages` | alle | Hypertable (`ts_received`) | festgelegt |
| `measurements` | `data` | Hypertable (`ts_device`) | festgelegt |
| `tcs_captures` | `data.m.tcs3448[]` | Hypertable (`ts_device`) | festgelegt |
| `telemetry` | `tele` | Hypertable (`ts_device`) | festgelegt |
| `alerts` | `alert` | normal | festgelegt |
| `errors` | `err` | normal | festgelegt |
| `logs` | `log` | normal | festgelegt |
| `commands` | `cmd` (vom Laptop) | normal | festgelegt |
| `command_acks` | `ack` | normal | festgelegt |
| `boots` | `info` | normal | festgelegt |
| `devices` | – | normal | festgelegt |
| `device_status` | `status` (Klartext, Last Will) | normal | festgelegt |
| `runs` | `run` (`ev: start/end`) | normal | festgelegt |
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
| Verweis auf Messreihen | natürlicher Schlüssel `(device_id, run_id)`, `run_id` ist `integer` vom Pico (Zähler im Flash, pro Gerät eindeutig) | `run_id` als Text: lesbarer, aber größer. Ersatzschlüssel `runs.id`: einspaltiger FK, der Ingestor muss aber für jede Nachricht auflösen, und die Rohdaten sind nicht selbsterklärend |
| Zahltypen | pro Spalte passend: Gleitkommawerte `double precision`, Zähler und Rohcounts `integer` | nur `real`: halber Speicher, aber Rundungsartefakte in pandas |
| Messwerte | wie vom Sensor geliefert. DHT22 und DS18B20 liefern physikalische Werte, TCS3448 Rohcounts. Umrechnung der Rohcounts in der Auswertung. | physikalische Werte für alles: Kalibrierfehler auf dem Pico wären nicht korrigierbar |
| Telemetrie | physikalisch (so liefert es das Schema) | – |
| Wertelisten | `text` + `CHECK` (ADR 0001, B4) | – |
| Firmware-Version | nur in `boots`, weil sie sich innerhalb eines Boots nicht ändert. Das Original bleibt in `raw_messages`. | pro Zeile: redundant |
| Einheiten | im Spaltennamen (`_c`, `_ms`, `_b`, `_v`, `_dbm`) | – |

## Kopfspalten

Alle Tabellen für Pico-Datensätze (`measurements`, `tcs_captures`, `telemetry`, `alerts`, `errors`, `logs`, `command_acks`) tragen diese Spalten:

| Spalte | Typ | Schema | Inhalt |
|---|---|---|---|
| `device_id` | `text`, `CHECK (device_id ~ '^[0-9a-f]{16}$')` | `dev` | |
| `boot_id` | `integer` | `boot` | Neustart-Zähler |
| `run_id` | `integer` | `run` | Zähler im Flash, pro Gerät eindeutig; in `measurements`/`tcs_captures` NOT NULL, sonst nullable |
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
| `telemetry`, `alerts`, `errors`, `logs`, `command_acks` | `(device_id, boot_id, seq, source, ts_device)` |

Das entspricht dem Schlüssel aus dem Schema (`(dev, run, seq)` für `data`, `(dev, boot, k, seq)` sonst). `k` ergibt sich aus der Tabelle, `source` kommt dazu, weil MQTT- und SD-Kopie nebeneinander liegen.

**Fremdschlüssel:** `(device_id, boot_id)` → `boots`, `(device_id, run_id)` → `runs` (greift nur, wenn `run_id` gesetzt ist).

## Zeit

Das Schema liefert `ts` der Pico-Datensätze in **ganzen Unix-Sekunden** (null, solange nicht synchronisiert) und `up` in Sekunden mit ms-Auflösung. Ein eigener Sync-Typ existiert nicht; die Synchronisation steht in `tele.ntp` (`last_up`, `last_corr`).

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
| `mqtt_retained` | `boolean`, nullable | RETAIN-Flag beim Empfang: `true` = gespeicherte Nachricht, die der Broker beim (Re-)Connect erneut zustellt |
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
| `dht22_t_c` | `double precision`, nullable, `CHECK (dht22_t_c between -40 and 80)` | `m.dht22.t` |
| `dht22_rh` | `double precision`, nullable, `CHECK (dht22_rh between 0 and 1)` | `m.dht22.rh`, Anteil, nicht Prozent |
| `ds18b20_t_c` | `double precision`, nullable, `CHECK (ds18b20_t_c between -55 and 125)` | Wert in `m.ds18b20` |

- `NULL` = Sensor hat nicht geantwortet.
- Pro Pico gibt es genau einen DS18B20; das Schema erzwingt genau einen Schlüssel in `m.ds18b20`. Seine ROM-ID steht in `boots.ds18b20_rom` (aus `info.ds18b20.rom`) statt in jeder Zeile. Der Ingestor prüft, dass der Schlüssel dazu passt.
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
| `ref_seq` | `integer` | `ref_seq`, zeigt auf `measurements (device_id, run_id, seq)` mit `run_id` aus dem Header |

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

### `logs`

Allgemeiner Diagnose-Strom der Firmware (`k = log`), getrennt von `errors`.

| Spalte | Typ | Schema |
|---|---|---|
| Kopfspalten | | |
| `level` | `text`, `CHECK (level in ('debug','info','warn','error'))` | `lvl` |
| `module` | `text` | `module` |
| `message` | `text` | `msg` |
| `context` | `jsonb`, nullable | `ctx`, nicht validiert |

### `commands` und `command_acks`

Zwei Tabellen, weil ein Befehl an `thesis/all/cmd` einen Ack pro Pico erzeugt.

**`commands`** (`k = cmd`, vom Laptop, ohne Pico-Header). Nur über MQTT, daher ohne `source`.

| Spalte | Typ | Schema |
|---|---|---|
| `cmd_id` | `uuid` PK | `id` |
| `target_device_id` | `text`, nullable | aus dem Topic; `NULL` bei `thesis/all/cmd` |
| `action` | `text`, `CHECK (action in ('start','stop'))` | `act` |
| `dur_s` | `integer`, nullable, `CHECK (dur_s > 0)` | `dur`, nur bei `start`; `NULL` = Standarddauer des Picos |
| `session_id` | `uuid`, nullable, FK `sessions` | `session`, nur bei `start` |
| `run_id` | `integer`, nullable | `run`, nur bei `stop`: die zu stoppende Messreihe |
| `ts_sent` | `timestamptz` | `ts`, Sendezeit des Laptops |
| `ts_received` | `timestamptz` | |

`CHECK ((action = 'start' and run_id is null) or (action = 'stop' and run_id is not null and dur_s is null and session_id is null))`. `params jsonb` entfällt, weil das Schema alle Felder typisiert.

**`command_acks`** (`k = ack`, vom Pico)

| Spalte | Typ | Schema |
|---|---|---|
| Kopfspalten | | `run_id` ist die Messreihe *nach* dem Befehl: die neue bei `start`, die gestoppte bei `stop` |
| `cmd_id` | `uuid` | `cmd_id` |
| `result` | `text`, `CHECK (result in ('ok','rejected','error'))` | `res` |
| `message` | `text`, nullable | `msg` |

Unique-Key wie alle Pico-Datensätze, zusätzlich `UNIQUE (cmd_id, device_id, source)`: ein Ack pro Pico und Befehl. **Kein FK auf `commands`**, weil ein Ack von der SD-Karte vor dem Befehl ankommen oder der Befehl bei MQTT-Ausfall fehlen kann; die Zuordnung prüft die Auswertung.

## Metadaten

### `devices`

| Spalte | Typ | Inhalt |
|---|---|---|
| `device_id` | `text` PK, `CHECK` 16 Hex-Zeichen | |
| `hardware_rev` | `text`, nullable | von Hand gepflegt |
| `notes` | `text`, nullable | von Hand gepflegt |
| `first_seen` | `timestamptz` | beim automatischen Anlegen gesetzt |

Views: `last_seen` (`max(ts_received)`) und der Name aus dem letzten Boot (`boots.device_name`). Ein eigenes Namensfeld gibt es nicht. Verworfen: `devices.label` von Hand, oder beides mit Vorrang für das manuelle Feld.

### `device_status`

Verlauf von online/offline aus `thesis/<device_id>/status`. Die Nachricht ist Klartext (`online` beim Verbinden, `offline` als Last Will vom Broker), retained, ohne JSON-Schema.

| Spalte | Typ | Inhalt |
|---|---|---|
| `id` | `bigint generated always as identity` PK | |
| `device_id` | `text`, FK `devices` | aus dem Topic |
| `status` | `text`, `CHECK (status in ('online','offline'))` | Payload |
| `ts_received` | `timestamptz` | einzige Zeitangabe; kein `boot`, keine Gerätezeit |
| `mqtt_retained` | `boolean` | `true` = beim (Re-)Connect des Ingestors erneut zugestellter, alter Zustand |

- Nur über MQTT, daher ohne `source`.
- Retained-Zustellungen werden gespeichert, aber markiert. Für Verlauf und Verfügbarkeit zählen nur Zeilen mit `mqtt_retained = false`; sonst erschiene nach jedem Neustart des Ingestors ein scheinbarer Statuswechsel.
- Grafana nutzt die Tabelle für die Flottenübersicht und den Alarm „Pico offline“ (sofort per Last Will, zusätzlich zu ausbleibender `telemetry`).

| Variante | Tradeoff |
|---|---|
| **Eigene Tabelle** ✅ | Sauberer Verlauf pro Pico, direkt nutzbar für Flottenübersicht, Verfügbarkeit und Offline-Alarm. Eine Tabelle mehr, nur Empfangszeit. |
| Nur in `raw_messages` | Kein Mehraufwand; Abfragen per Topic-Filter umständlich. |
| Ignorieren, offline nur über ausbleibende `telemetry` | Am einfachsten; Offline-Erkennung erst nach der gewählten Frist statt sofort. |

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

### `runs`

Aus `k = run` mit `ev = start` bzw. `ev = end`. Die Zeile entsteht beim Start (oder als Platzhalter) und wird beim Ende ergänzt.

| Spalte | Typ | Schema |
|---|---|---|
| `device_id`, `run_id` | PK | `dev`, `run` |
| `boot_id` | `integer`, FK `(device_id, boot_id)` → `boots` | `boot` |
| `session_id` | `uuid`, nullable, FK `sessions` | Start: `session` |
| `is_placeholder` | `boolean` | Start noch nicht empfangen |
| `planned_duration_s` | `integer`, nullable | Start: `dur`, `NULL` = unbegrenzt |
| `start_cmd_id` | `uuid`, nullable | Start: `cmd_id`, `NULL` = am Gerät gestartet |
| `stop_cmd_id` | `uuid`, nullable | Ende: `cmd_id`, `NULL` = nicht per Befehl beendet |
| `ts_start`, `ts_end` | `timestamptz`, nullable | `ts` von Start bzw. Ende (beste bekannte Zeit wie `ts_device`) |
| `ts_quality_start`, `ts_quality_end` | `text`, nullable, `CHECK` wie `ts_quality` | |
| `uptime_start_ms`, `uptime_end_ms` | `bigint`, nullable | `up` von Start bzw. Ende |
| `seq_start`, `seq_end` | `integer`, nullable | `seq` der `run`-Datensätze (zählt pro Boot), für die Lückenprüfung dieses Typs |
| `state` | `text`, `CHECK (state in ('running','finished','aborted'))` | |
| `end_reason` | `text`, nullable, `CHECK (end_reason in ('duration','manual','error','aborted'))` | Ende: `reason`; `aborted` setzt nur die Pipeline |
| `n_data` | `integer`, nullable | Ende: `n_data`; die `data`-`seq` der Messreihe laufen von 0 bis `n_data − 1` |
| `sd_imported_at` | `timestamptz`, nullable | |
| `notes` | `text`, nullable | |

`run`-Datensätze kommen über MQTT und SD. Welche Quelle zuerst ankommt, füllt die Zeile; die andere Kopie steht nur in `raw_messages`. Die Vollständigkeitsprüfung ist `count(*) = n_data` pro Quelle in `measurements`.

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

Aus `k = session` (vom Laptop, ohne Pico-Header).

| Spalte | Typ | Schema |
|---|---|---|
| `session_id` | `uuid` PK | `id`, von der CLI erzeugt |
| `is_placeholder` | `boolean` | `true`, solange die `session`-Nachricht fehlt |
| `title` | `text`, nullable; `CHECK (is_placeholder or title is not null)` | `title` |
| `description` | `text`, nullable | `desc` |
| `setup` | `text`, nullable | `setup` |
| `created_by` | `text`, nullable | `by` |
| `created_at` | `timestamptz`, nullable | `ts`, Zeit auf dem Laptop |
| `ts_received` | `timestamptz` | Eintreffen der `session`-Nachricht bzw. Anlegen des Platzhalters |

**Platzhalter:** `runs`, `commands` und `annotations` verweisen per FK auf `sessions`. MQTT garantiert keine Reihenfolge über Topics hinweg, und die `session`-Nachricht kann fehlen. Trifft eine unbekannte `session_id` ein, legt der Ingestor deshalb eine Platzhalter-Session an (wie bei `boots` und `runs`); die `session`-Nachricht füllt sie später auf. Der FK wird sofort geprüft (nicht `DEFERRABLE`), der Ingestor legt den Platzhalter also vor dem verweisenden Datensatz an.

| Variante | Tradeoff |
|---|---|
| **FK + Platzhalter** ✅ | Jede `session_id` ist auflösbar, gleiches Muster wie `boots`/`runs`, Ingest blockiert nie. `title` kann in der DB nicht als Pflichtfeld erzwungen werden (nur per `CHECK` für echte Sessions); eine falsche UUID wird still zur Geister-Session. |
| Kein FK | Am einfachsten, `sessions` enthält nur echte Sessions. Verwaiste IDs sind möglich und nur per Abfrage auffindbar; weicht vom Rest des Designs ab. |
| zusätzlich `DEFERRABLE INITIALLY DEFERRED` | Würde Platzhalter im Normalbetrieb überflüssig machen, weil Session und Verweis meist im selben Batch landen. Verworfen: der Ingestor legt Platzhalter ohnehin an, ein zweiter Mechanismus bringt nur Komplexität. |

**Überwachung:** Platzhalter, die nach einer Frist (z. B. 1 h) noch `is_placeholder = true` sind, deuten auf eine verlorene Nachricht oder eine falsche UUID. Das gilt für `sessions`, `boots` und `runs` gleichermaßen; ein Grafana-Panel bzw. Alert zeigt sie an.

### `run_tags`

| Spalte | Typ |
|---|---|
| `device_id`, `run_id` | FK `runs` |
| `key` | `text` |
| `value` | `text` |

PK `(device_id, run_id, key)`: **ein Wert pro Schlüssel**. Verworfen: mehrere Werte pro Schlüssel mit PK inklusive `value`.

### `annotations`

Aus `k = annotation` (vom Laptop, ohne Pico-Header).

| Spalte | Typ | Schema |
|---|---|---|
| `annotation_id` | `uuid` PK | `id`, von der CLI erzeugt; verhindert Duplikate durch QoS 1 |
| `ts` | `timestamptz` | `ts`, Zeitpunkt, auf den sich die Notiz bezieht |
| `text` | `text` | `text` |
| `device_id` | `text`, nullable, FK `devices` | `dev` |
| `run_id` | `integer`, nullable, FK `(device_id, run_id)` → `runs` | `run`, `CHECK (run_id is null or device_id is not null)` |
| `session_id` | `uuid`, nullable, FK `sessions` | `session` |
| `ts_received` | `timestamptz` | |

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

## Schemaänderungen v1 → v2

Das Schema wird im Firmware-Repo aus Pydantic-Modellen erzeugt. Für diese Entscheidungen wurde es auf `v2` angehoben (brechende Änderungen, `v` = 2). Der Parser muss `v1` weiter lesen können, falls es SD-Karten mit `v1` gibt.

| # | Änderung in `v2` | Grund |
|---|---|---|
| 1 | `run` im Header aller Pico-Typen, `null` außerhalb einer Messreihe; in `data` Pflicht. Zähler im Flash wie `boot`, vor dem Start-Datensatz erhöht: IDs können bei Stromausfall übersprungen, aber nie doppelt vergeben werden. | Messreihen setzt die Firmware |
| 2 | Typ `run` mit `ev: start` (`dur`, `session`, `cmd_id`) bzw. `ev: end` (`cmd_id`, `reason`, `n_data`) | `runs` |
| 3 | `seq` pro Typ: bei `data` pro Messreihe ab 0, sonst pro Boot | ADR 0001, `seq` |
| 4 | Typ `log` (`lvl`, `module`, `msg`, `ctx`) | `logs` |
| 5 | Typ `cmd` (vom Laptop, `act: start/stop`) und `ack` (`cmd_id`, `res`, `msg`) | `commands`, `command_acks` |
| 6 | `info.ds18b20.rom`; `data.m.ds18b20` hat genau einen Schlüssel | `boots.ds18b20_rom` |
| 7 | Typen `session` und `annotation` (vom Laptop, mit UUID `id`) | ADR 0001, B3 |

Entscheidungen im Schema-Repo: `run` als Zähler im Flash (statt `boot · 1000 + n`), ein Typ `run` mit `ev` (statt `run_start`/`run_end`), neue Version `v2` (statt `v1` zu ändern).

## Offene Punkte

- Umrechnung der TCS3448-Rohcounts (Normierung auf Gain und Integrationszeit, Kalibrierung): Parameter voraussichtlich in der Ergebnis-DB, mit dem Entwurf der Ergebnis-DB klären
