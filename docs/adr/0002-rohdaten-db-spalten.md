# ADR 0002: Spalten der Rohdaten-Datenbank

Stand: 2026-10-02
Status: angenommen

Baut auf [ADR 0001](0001-rohdaten-db.md) auf und legt die Spalten aller Tabellen der Rohdaten-DB fest. Grundlage ist das Nachrichtenschema `v3` (`datenspec` v1.0.0, JSON-Schemas im Submodul [`external/Thesis-Datenspec/schemas/`](../../external/Thesis-Datenspec/schemas/)). Die Änderungen gegenüber `v1`, die für diese Entscheidungen nötig waren, stehen im Abschnitt [Schemaänderungen v1 → v2](#schemaänderungen-v1--v2).

**(angepasst durch ADR 0003)** Der Ingest ist ELT ([ADR 0003](0003-ingest-elt.md)): Die Ingest-Dienste (MQTT-Ingest, SD-Importer) schreiben nur `raw_messages` und `imports`; alle übrigen Tabellen schreibt `processor`. Wo dieses Dokument vom „Ingestor“ spricht, ist für alles außer dem Anlanden `processor` gemeint.

**(angepasst durch ADR 0004)** Das Logging-Konzept ([ADR 0004](0004-logging.md)) ergänzt `imports.error` und die Tabelle `ingest_events` (Ereignisse des MQTT-Ingests) samt View `ingest_connections`.

**(angepasst durch ADR 0012)** Der SD-Importer ([ADR 0012](0012-sd-importer.md)) legt fest, was `imports.lines_total`, `imports.archive_path`, `failed` und bei SD-Zeilen `raw_messages.device_id` und `line_no` genau enthalten.

## Überblick

| Tabelle | Quelle (`k`) | Art | Status |
|---|---|---|---|
| `raw_messages` | alle | Hypertable (`ts_received`) | festgelegt |
| `raw_processing` | – | Hypertable (`ts_received`) | festgelegt in [ADR 0003](0003-ingest-elt.md#b2-spalten) |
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
| `device_notes`, `run_notes` | – (von Hand) | normal | festgelegt in [ADR 0003, F1](0003-ingest-elt.md#f1-handgepflegte-daten-in-eigenen-tabellen) |
| `device_status` | `status` (Klartext, Last Will) | normal | festgelegt |
| `runs` | `run` (`ev: start/end`) | normal | festgelegt |
| `run_events` | – | normal | festgelegt |
| `sessions` | `session` | normal | festgelegt |
| `run_tags` | `tag` (vom Laptop) | normal | festgelegt |
| `annotations` | `annotation` | normal | festgelegt |
| `imports` | – | normal | festgelegt |
| `ingest_events` | – (MQTT-Ingest selbst) | normal | festgelegt in [ADR 0004, G2](0004-logging.md#g2-ingest_events) |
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
| `telemetry` | `(device_id, boot_id, seq, source, ts_device)` |
| `alerts`, `errors`, `logs`, `command_acks` | `(device_id, boot_id, seq, source)`, **ohne** `ts_device` |

Bei Hypertables verlangt TimescaleDB die Zeitspalte im Schlüssel; der feste Anker pro Boot (siehe [Zeit](#zeit)) sorgt dafür, dass Duplikate trotzdem erkannt werden. `alerts`, `errors`, `logs` und `command_acks` sind normale Tabellen: Ihr Schlüssel kommt ohne `ts_device` aus, Duplikate werden allein über `seq` erkannt, und `ON CONFLICT (device_id, boot_id, seq, source)` funktioniert direkt. Verworfen: dasselbe Muster mit `ts_device` für alle Pico-Tabellen (einheitlich, aber unnötig abhängig von der Zeitschätzung).

Das entspricht dem Schlüssel aus dem Schema (`(dev, run, seq)` für `data`, `(dev, boot, k, seq)` sonst). `k` ergibt sich aus der Tabelle, `source` kommt dazu, weil MQTT- und SD-Kopie nebeneinander liegen.

**Fremdschlüssel:** `(device_id, boot_id)` → `boots`, `(device_id, run_id)` → `runs` (greift nur, wenn `run_id` gesetzt ist).

**Zeitqualität:** `CHECK ((ts_quality = 'synced') = (ts_device_reported IS NOT NULL))`: `synced` heißt genau, dass der Pico `ts` gemeldet hat. Gilt in jeder Tabelle mit beiden Spalten: `boots` (`002`), `measurements`, `tcs_captures`, `telemetry` (`003`) sowie `alerts`, `errors`, `logs`, `command_acks` (`004`). Nicht in `raw_messages` (hat die Spalten nicht) und nicht in `runs` (keine gemeldete Originalzeit).

## Zeit

Das Schema liefert `ts` der Pico-Datensätze in **ganzen Unix-Sekunden** (null, solange nicht synchronisiert) und `up` in Sekunden mit ms-Auflösung. Ein eigener Sync-Typ existiert nicht; die Synchronisation steht in `tele.ntp` (`last_up`, `last_corr`).

**Beim Ingest:**
- `ts_device_reported` = `ts`
- `ts_device` = `ts`, sekundengenau; bei `ts` = null `ts_device = boots.ts_anchor + up`
- **Fester Anker pro Boot:** Beim ersten Kontakt mit einem Boot (egal welcher Datensatz, auch als Platzhalter) setzt der Ingestor `boots.ts_anchor = ts_received − up` bzw. beim SD-Import `Import-Zeitpunkt − up`, also die geschätzte Wall-Clock-Zeit bei `up = 0`. Der Anker wird danach nie mehr geändert. **(angepasst durch ADR 0003)** Gesetzt wird er von `processor` aus `raw_messages.ts_received` der ersten verarbeiteten Nachricht des Boots (bei SD-Zeilen ist das der Import-Zeitpunkt); damit ist er auch beim Neuaufbau reproduzierbar.
- Warum: Die Hypertables erzwingen Eindeutigkeit nur mit der Zeitspalte im Schlüssel (`… seq, source, ts_device`). Eine Schätzung pro Empfang würde für ein QoS-Duplikat oder eine zweite SD-Kopie ein anderes `ts_device` liefern, das Duplikat würde nicht erkannt. Mit dem Anker hängt die Schätzung nur von `up` ab und ist für denselben Datensatz immer gleich.

| Variante | Tradeoff |
|---|---|
| **Fester Anker pro Boot** ✅ | Duplikate unsynchronisierter Datensätze werden von der DB erkannt. Eine Spalte mehr in `boots`; wird ein Boot zuerst per SD gesehen, ist der Anker so grob wie der Import-Zeitpunkt. |
| Duplikatprüfung auf `(device_id, run_id, seq, source)` im Ingestor | Schätzung bleibt unverändert; Eindeutigkeit nicht mehr von der DB garantiert, bei zwei Schreibern (Ingestor, SD-Importer) können Duplikate durchrutschen. |
| Schätzung pro Empfang beibehalten | Kein Aufwand; unsynchronisierte Duplikate landen doppelt und verfälschen die Verlustprüfung. |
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
| `device_id` | `text`, nullable | aus Topic bzw. Inhalt, fehlt bei unlesbaren Nachrichten. **(angepasst durch ADR 0006)** MQTT: nur aus dem Topic und nur bei Topics, die ein Pico sendet; bei Befehlen an einen Pico (`thesis/<dev>/cmd`), `thesis/all/cmd` und `thesis/laptop/…` `NULL`, damit `last_seen` nur Lebenszeichen der Picos zählt. **(angepasst durch ADR 0012)** SD: immer `NULL`, der Importer parst nicht; das Gerät steht in `raw_processing` |
| `import_id` | `bigint`, nullable, FK `imports` | nur SD |
| `line_no` | `integer`, nullable | Zeilennummer in der SD-Datei. **(angepasst durch ADR 0012)** ab 1; übersprungene Leerzeilen hinterlassen Lücken |
| `mqtt_dup` | `boolean`, nullable | DUP-Flag des Brokers |
| `mqtt_retained` | `boolean`, nullable | RETAIN-Flag beim Empfang: `true` = gespeicherte Nachricht, die der Broker beim (Re-)Connect erneut zustellt |
| `payload` | `text` | Original |
| `decode_note` | `text`, nullable | **(angepasst durch ADR 0003, vorher `parse_error`)** Vermerk der Ingest-Dienste, welche ungültigen Bytes ersetzt oder entfernt wurden; `NULL` = `payload` ist byte-genau das Original. **(angepasst durch ADR 0006)** Lehnt die DB eine Zeile trotzdem ab, speichern die Ingest-Dienste eine Ersatzzeile: `payload` als Base64 der Originalbytes, `device_id` `NULL`, `decode_note` mit Grund und SQLSTATE. Das Ergebnis der Verarbeitung steht in `raw_processing` |

**`payload` als `text`:**

| Variante | Tradeoff |
|---|---|
| **`text`** ✅ | Lesbar und exakt. Kann aber weder ungültiges UTF-8 noch NUL-Bytes speichern. |
| `bytea` | Byte für Byte exakt, zum Lesen ist `convert_from()` nötig. |
| `jsonb` | Direkt abfragbar. Normalisiert die Daten und kann ungültiges JSON nicht speichern, also genau die Fälle, für die die Tabelle da ist. |

**Ungültige Bytes** (z. B. Nullbytes am Ende einer SD-Datei nach einem Stromausfall): Sie werden ersetzt bzw. entfernt, und `decode_note` beschreibt, was verändert wurde (**angepasst durch ADR 0003**; `processor` verarbeitet die Nachricht trotzdem normal). Bei SD-Dateien liegt das Original im Dateiarchiv. Bei MQTT gehen die Originalbytes in diesem seltenen Fall verloren. Verworfen: solche Zeilen gar nicht speichern und nur zählen.

### `measurements`

Ein Messzyklus (`k = data`). DHT22 und DS18B20 als Spalten, der TCS3448 in `tcs_captures`.

| Spalte | Typ | Schema |
|---|---|---|
| Kopfspalten | | |
| `dht22_t_c` | `double precision`, nullable, `CHECK (dht22_t_c between -40 and 80)` | `m.dht22.t` |
| `dht22_rh` | `double precision`, nullable, `CHECK (dht22_rh between 0 and 1)` | `m.dht22.rh`, Anteil, nicht Prozent |
| `ds18b20_t_c` | `double precision`, nullable, `CHECK (ds18b20_t_c between -55 and 125)` | Wert in `m.ds18b20` |

- `NULL` = Sensor hat nicht geantwortet.
- Pro Pico gibt es genau einen DS18B20; das Schema erzwingt genau einen Schlüssel in `m.ds18b20`. Seine ROM-ID steht in `boots.ds18b20_rom` (aus `info.ds18b20.rom`) statt in jeder Zeile. `processor` prüft, dass der Schlüssel dazu passt (**angepasst durch ADR 0003**); **(angepasst durch ADR 0009)** nur bei bekannter ROM, sonst (Platzhalter-Boot) ungeprüft; eine Abweichung ist `error`/`mapping` (`ds18b20_rom_mismatch`).
- 85.0 °C (Einschaltwert des DS18B20) wird unverändert gespeichert. Ihn als verdächtig zu markieren ist Sache der Auswertung.

### `tcs_captures`

Eine Zeile pro Messung des TCS3448 (`data.m.tcs3448[]`).

| Spalte | Typ | Schema |
|---|---|---|
| Kopfspalten | | |
| `capture_idx` | `smallint` | Position in der Liste, gleich `run_captures.capture_idx` des Schritts |
| `ill` | `text`, `CHECK (ill in ('dark','nir','blue','vis'))` | `ill`, LED der Aufnahme |
| `gated` | `boolean`, `CHECK tcs_captures_dark_not_gated` | `gated` (seit v0.6.0): LEDs während der Integration aus; nie bei `dark` |
| `led_nir`, `led_blue`, `led_vis` | `double precision`, `CHECK between 0 and 1` | `led.*`, PWM-Sollwert des Pulses dieser Aufnahme |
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

Zwischen zwei Hypertables ist kein FK möglich. Die Zuordnung zu `measurements` stellt `processor` sicher (**angepasst durch ADR 0003**), indem er beide Tabellen in derselben Transaktion schreibt.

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
| `ref_seq` | `integer`, nullable, `CHECK (ref_seq >= 0)` | `ref_seq`, zeigt auf `measurements (device_id, run_id, seq)` mit `run_id` aus dem Header. `NULL` genau dann, wenn `run_id` `NULL` ist (Alarm außerhalb einer Messreihe, seit v0.5.0): `CHECK ((run_id IS NULL) = (ref_seq IS NULL))` |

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
| `profile` | `text`, nullable | `profile`, nur bei `start`; `NULL` = Standardprofil des Picos (seit v0.4.0). Welches Profil die Messreihe tatsächlich nutzte, steht in `runs.profile` |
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
| `first_seen` | `timestamptz NOT NULL` | beim automatischen Anlegen gesetzt: `ts_received` der auslösenden Nachricht (**angepasst durch ADR 0003**, vorher `now()`). **(angepasst durch ADR 0009)** Auch eine Notiz (`annotation`) zu einem unbekannten Pico legt ihn an; `first_seen` ist dann der Empfang der Notiz, kein Lebenszeichen |

**(angepasst durch ADR 0003)** `hardware_rev` und `notes` stehen nicht mehr in `devices`, sondern in der von Hand gepflegten Tabelle `device_notes (device_id PK, hardware_rev, notes)` ohne FK, damit sie einen Neuaufbau überstehen ([ADR 0003, F1](0003-ingest-elt.md#f1-handgepflegte-daten-in-eigenen-tabellen)).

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
| `created_at` | `timestamptz NOT NULL` | Anlegezeit der Zeile in der Pipeline: `ts_received` der auslösenden Nachricht (**angepasst durch ADR 0003**, vorher `DEFAULT now()`); Alter offener Platzhalter |
| `ts_anchor` | `timestamptz NOT NULL` | geschätzte Wall-Clock-Zeit bei `up = 0`, beim ersten Kontakt gesetzt und nie geändert; Grundlage für `ts_device` unsynchronisierter Datensätze (siehe [Zeit](#zeit)) |
| `fw` | `text`, nullable | `fw` |
| `device_name` | `text`, nullable | `sys.device_name` |
| `reset_cause` | `text`, nullable | `sys.reset_cause` |
| `has_ds18b20`, `has_dht22`, `has_tcs3448` | `boolean`, nullable | `sensors.*` |
| `ds18b20_rom` | `text`, nullable, `CHECK` 16 Hex-Zeichen | **neu im Schema** |
| `ds18b20_resolution_bits` | `smallint`, nullable, `CHECK between 9 and 12` | `ds18b20.resolution_bits` |
| `tcs_smux_mode` | `smallint`, nullable | `tcs3448.smux_mode` |
| `tcs_agc` | `boolean`, nullable | `tcs3448.agc` |
| `led_nir_peak_nm` | `smallint`, nullable | `leds[id=nir].peak_nm` |
| `led_blue_peak_nm` | `smallint`, nullable | `leds[id=blue].peak_nm` |
| `led_vis_peak_nm` | `smallint`, nullable | `leds[id=vis].peak_nm`, immer `NULL` |
| `led_nir_pin`, `led_blue_pin`, `led_vis_pin` | `smallint`, nullable, `CHECK (>= 0)` | `leds[id=…].pin`, GPIO-Nummer |
| `pio_hz` | `integer`, nullable | `pio.hz` |
| `pio_prog` | `text`, nullable | `pio.prog` |
| `pwm_hz` | `integer`, nullable | `pwm.hz` |
| `pwm_sync` | `boolean`, nullable | `pwm.sync` |
| `sd_total_b`, `sd_free_b` | `bigint`, nullable | `sd.*`, `NULL` ohne SD-Karte |
| `ts_device`, `ts_device_reported`, `ts_quality`, `uptime_ms`, `ts_received`, `source` | wie Kopfspalten, nullable | Zeitpunkt der `info`-Nachricht |

Zusätzlich `CHECK (sd_free_b <= sd_total_b)` und `CHECK ((ts_quality = 'synced') = (ts_device_reported IS NOT NULL))`: `synced` heißt genau, dass der Pico `ts` gemeldet hat.

Die `info`-Spalten sind nullable, weil `processor` (**angepasst durch ADR 0003**) einen **Platzhalter** anlegt, wenn Daten vor `info` ankommen (analog zu `runs`).

| Entscheidung | Verworfen |
|---|---|
| Eigene Tabelle `boots`, `runs` verweist darauf | `info`-Felder in jede Messreihe kopieren: redundant, und Boot-Daten ohne Messreihe hätten keinen Platz |
| LEDs als feste Spalten, Reihenfolge als `text[]` (die LED-IDs sind fest) | Untertabelle `boot_leds`: flexibler, aber ein Join mehr. `jsonb`: nicht typisiert. |
| GPIO-Pins der LEDs als Spalten `led_*_pin` (geändert 2026-09-30): vollständiges Abbild von `info`; welche Verdrahtung ein Boot hatte, ist direkt abfragbar | Pins nicht speichern, nur im Original in `raw_messages` (ursprüngliche Entscheidung); `info.leds[].pin` aus dem Schema entfernen |
| ROM-ID des DS18B20 in `info`/`boots` | ROM-ID in jeder Messwertzeile: bei genau einem Sensor redundant |
| `info.profiles` (Namen und Standardprofil, seit v0.4.0) nicht speichern (2026-10-18): was eine Messreihe tatsächlich nutzte, steht in `runs`; das Original bleibt in `raw_messages` | Spalten `profile_names text[]`, `profile_default text` |

### `runs`

Aus `k = run` mit `ev = start` bzw. `ev = end`. Die Zeile entsteht beim Start (oder als Platzhalter) und wird beim Ende ergänzt.

| Spalte | Typ | Schema |
|---|---|---|
| `device_id`, `run_id` | PK | `dev`, `run` |
| `boot_id` | `integer`, FK `(device_id, boot_id)` → `boots` | `boot` |
| `session_id` | `uuid`, nullable, FK `sessions` | Start: `session` |
| `is_placeholder` | `boolean` | Start noch nicht empfangen |
| `created_at` | `timestamptz NOT NULL` | Anlegezeit der Zeile in der Pipeline: `ts_received` der auslösenden Nachricht (**angepasst durch ADR 0003**, vorher `DEFAULT now()`); Alter offener Platzhalter |
| `planned_duration_s` | `integer`, nullable | Start: `dur`, `NULL` = unbegrenzt |
| `start_cmd_id` | `uuid`, nullable | Start: `cmd_id`, `NULL` = am Gerät gestartet |
| `stop_cmd_id` | `uuid`, nullable | Ende: `cmd_id`, `NULL` = nicht per Befehl beendet |
| `ts_start`, `ts_end` | `timestamptz`, nullable | `ts` von Start bzw. Ende (beste bekannte Zeit wie `ts_device`) |
| `ts_quality_start`, `ts_quality_end` | `text`, nullable, `CHECK` wie `ts_quality` | |
| `uptime_start_ms`, `uptime_end_ms` | `bigint`, nullable | `up` von Start bzw. Ende |
| `seq_start`, `seq_end` | `integer`, nullable | `seq` der `run`-Datensätze (zählt pro Boot), für die Lückenprüfung dieses Typs |
| `profile` | `text`, nullable | Start: `profile`, das tatsächlich genutzte Profil (seit v0.4.0) |
| `sample_interval_ms` | `integer`, nullable, `CHECK (> 0)` | Start: `cfg.sample_interval_ms` (bis v0.3.0 `boots`, aus `info.sys`) |
| `gain_mode` | `text`, nullable, `CHECK (gain_mode in ('fixed','ams','dark'))` | Start: `cfg.capture.gain_control.mode` (seit v0.5.0); Pflicht in `runs_start_complete` |
| `gain_stages` | `smallint[]`, nullable, `CHECK` Werte 0…12 | Start: `cfg.capture.gain_control.stages`; `NULL` genau bei `gain_mode = 'fixed'` (`runs_gain_stages_mode`) |
| `state` | `text`, `CHECK (state in ('running','finished'))` | **angepasst durch ADR 0003:** ohne `aborted`, das die View `runs_current` berechnet |
| `end_reason` | `text`, nullable, `CHECK (end_reason in ('duration','manual','error'))` | Ende: `reason` (**angepasst durch ADR 0003:** ohne `aborted`) |
| `n_data` | `integer`, nullable | Ende: `n_data`; die `data`-`seq` der Messreihe laufen von 0 bis `n_data − 1` |
| `sd_imported_at` | `timestamptz`, nullable | |

`run`-Datensätze kommen über MQTT und SD. Welche Quelle zuerst ankommt, füllt die Zeile; die andere Kopie steht nur in `raw_messages`. **(angepasst durch ADR 0003)** Maßgeblich ist, welche Quelle `processor` zuerst verarbeitet; die andere Kopie bekommt in `raw_processing` `result = superseded`. Dasselbe gilt für `info` und `boots`. Die Vollständigkeitsprüfung ist `count(*) = n_data` pro Quelle in `measurements`.

**Zustand und Grund passen zusammen** (**angepasst durch ADR 0003:** ohne den Fall `aborted`):

```sql
CHECK ((state = 'running'  AND end_reason IS NULL)
    OR (state = 'finished' AND end_reason IN ('duration','manual','error')))
```

Fängt Fehler in `processor` ab (**angepasst durch ADR 0003**); eine Zustandsänderung setzt beide Spalten in einem `UPDATE`.

**Weitere Konsistenzregeln:** echte Messreihen haben die Start-Felder einschließlich Profil und Einstellungen (`runs_start_complete`), `finished` hat die Ende-Felder und `n_data` (`runs_end_complete`), `running` hat keine Ende-Felder (`runs_running_without_end`), das Ende liegt nach dem Start (`uptime_end_ms >= uptime_start_ms`, `seq_end > seq_start`; Start und Ende sind `run`-Datensätze im selben Boot).

**Ende nach `aborted`** (**angepasst durch ADR 0003**): `aborted` wird nicht mehr gespeichert, ein spätes Ende ist einfach `running` → `finished`. Ob eine laufende Messreihe in Wahrheit schon zu Ende ist, berechnet die View `runs_current` (`effective_state`: `aborted` bei neuerem Boot oder neuerer Messreihe desselben Picos, `overdue` bei `created_at` + `planned_duration_s` + 20 min < `now()`), siehe [ADR 0003, G](0003-ingest-elt.md#g-ende-einer-messreihe-aborted-und-overdue-berechnet). Die frühere Entscheidung „auf `finished` korrigieren, Zwischenstand in `run_events`“ entfällt damit.

**Spaltenweises `UPDATE`:** `processor` (**angepasst durch ADR 0003**, vorher `ingestor`) bekommt `UPDATE` nur auf die Spalten, die er setzt (`GRANT UPDATE (is_placeholder, session_id, planned_duration_s, start_cmd_id, stop_cmd_id, ts_start, ts_quality_start, uptime_start_ms, seq_start, profile, sample_interval_ms, gain_mode, gain_stages, ts_end, ts_quality_end, uptime_end_ms, seq_end, state, end_reason, n_data, sd_imported_at) ON runs TO processor`). **(angepasst durch ADR 0003)** `runs.notes` entfällt; Notizen zu Messreihen stehen in der von Hand gepflegten Tabelle `run_notes (device_id, run_id, notes)`, PK `(device_id, run_id)`, ohne FK ([ADR 0003, F1](0003-ingest-elt.md#f1-handgepflegte-daten-in-eigenen-tabellen)). Handgepflegte Spalten in Tabellen von `processor` gibt es nicht mehr.

### `run_captures`

**(seit v0.6.0)** Die Schritte des TCS3448-Zyklus einer Messreihe (`cfg.capture.captures` im `run`-Start), eine Zeile pro Schritt. Ersetzt `runs.capture_sequence`, `capture_settle_ms` und `capture_on_ms`. Schreibt `processor` zusammen mit den Start-Feldern von `runs`, nur per `INSERT`.

| Spalte | Typ | Schema |
|---|---|---|
| `device_id`, `run_id` | wie `runs`, FK auf `runs` | Header |
| `capture_idx` | `smallint`, `CHECK (>= 0)` | Position in `captures`; dieselbe Position hat die Aufnahme in `data.m.tcs3448` (`tcs_captures.capture_idx`) |
| `ill` | `text`, `CHECK` wie `tcs_captures.ill` | `ill` |
| `gap_ms`, `settle_ms`, `delay_ms`, `on_ms` | `integer`, `CHECK (>= 0)` | Phasen in Zeitfolge: alle LEDs aus, LED an, LED aus, LED an ab Start der Integration |
| `gated` | `boolean`, generiert `delay_ms > 0` | wie `CaptureStep.gated`; erleichtert den Join mit `tcs_captures.gated` |

PK `(device_id, run_id, capture_idx)`. `CHECK run_captures_timing` bildet die Regeln von `CaptureStep` ab (`dark`: `settle_ms`, `delay_ms`, `on_ms` = 0; gated: `settle_ms > 0`, `on_ms = 0`; sonst `on_ms > 0`). Seit v1.0.0 darf eine Messreihe mehrere `dark` haben (ein Dunkelwert je Gain/Integration); welches `dark` zu einer beleuchteten Aufnahme gehört, ist das letzte davor (kleinere `capture_idx`) und wird nicht gespeichert. „Mindestens ein `dark`“ und „mindestens ein Schritt“ prüft nur die Spec beim Parsen; ein `CHECK` in `runs` kann keine Zeilen einer anderen Tabelle sehen.

| Variante | Tradeoff |
|---|---|
| **eigene Tabelle** ✅ | Regeln als einfache Zeilen-`CHECK`s, Join mit `tcs_captures` über `capture_idx`. Eine Tabelle mehr für `processor`, Neuaufbau und Rechte. |
| parallele Arrays in `runs` | kein Join, aber Längengleichheit und die Regeln je Schritt nur umständlich prüfbar |
| `jsonb` in `runs` | am wenigsten Code, aber ohne Prüfung in der DB; Auswertungen brauchen `jsonb_array_elements` |

Entscheidung des Nutzers, 2026-10-30.

### `run_events`

Lebenslauf einer Messreihe: Zustandswechsel **und** Meilensteine ohne Zustandswechsel. Nur ergänzt, nie geändert.

| Spalte | Typ | Inhalt |
|---|---|---|
| `id` | `bigint generated always as identity` PK | |
| `device_id`, `run_id` | `NOT NULL`, FK `(device_id, run_id)` → `runs` | |
| `ts` | `timestamptz NOT NULL` | Zeitpunkt in der Pipeline, nicht auf dem Pico: `ts_received` der auslösenden Nachricht (**angepasst durch ADR 0003**, vorher `DEFAULT now()`) |
| `old_state` | `text NULL`, `CHECK` wie `runs.state` | `NULL` beim Anlegen durch den Start-Datensatz |
| `new_state` | `text NOT NULL`, `CHECK` wie `runs.state` | bei Meilensteinen gleich `old_state` |
| `trigger` | `text NOT NULL`, `CHECK (trigger in ('run_start','run_end','sd_import'))` | Auslöser (**angepasst durch ADR 0003:** ohne `timeout` und `manual`) |
| `source` | `source_t` | Übertragungsweg des auslösenden Datensatzes; bei `sd_import` immer `sd`. **(angepasst durch ADR 0003)** Ohne `timeout` und `manual` ist `source` immer gesetzt und kann `NOT NULL` werden |
| `detail` | `text NULL` | z. B. `cmd_id`, Dateiname des Imports |

| Situation | `old_state` → `new_state` | `trigger` | `source` |
|---|---|---|---|
| Start-Datensatz legt die Messreihe an | `NULL` → `running` | `run_start` | `mqtt`/`sd` |
| Start-Datensatz füllt einen Platzhalter auf | `running` → `running` | `run_start` | `mqtt`/`sd` |
| Start-Datensatz füllt einen schon beendeten Platzhalter (Ende kam zuerst) (**angepasst durch ADR 0009**) | `finished` → `finished` | `run_start` | `mqtt`/`sd` |
| Ende kommt | `running` → `finished` | `run_end` | `mqtt`/`sd` |
| SD-Datei importiert (`sd_imported_at` gesetzt) | unverändert | `sd_import` | `sd` |

| Entscheidung | Verworfen |
|---|---|
| Kein Ereignis für das Anlegen eines Platzhalters; ein aufgefüllter Platzhalter zeigt sich als `run_start` mit `running` → `running` | Eigener Auslöser `placeholder` (`NULL` → `running`) |
| Alle Meilensteine, auch ohne Zustandswechsel | Nur Zustandswechsel (`CHECK (old_state <> new_state)`); SD-Import wäre dann nur als Zeitstempel in `runs` sichtbar |
| Spalte `source` für den Übertragungsweg | Übertragungsweg nur über den Auslöser (`sd_import`) ableiten |
| **(ADR 0003)** Kein `timeout` (`aborted` wird berechnet) und kein `manual` (keine Handänderungen an Projektionen) | beide Auslöser behalten |

Rechte: `processor` (**angepasst durch ADR 0003**, vorher Ingestor und SD-Importer) schreibt nur (`INSERT`), jeweils in derselben Transaktion wie die Änderung an `runs`. Das Ereignis `sd_import` schreibt er beim Abschluss eines Imports ([ADR 0003, D3](0003-ingest-elt.md#d3-abschluss-durch-processor)).

### `sessions`

Aus `k = session` (vom Laptop, ohne Pico-Header).

| Spalte | Typ | Schema |
|---|---|---|
| `session_id` | `uuid` PK | `id`, von der CLI erzeugt |
| `is_placeholder` | `boolean` | `true`, solange die `session`-Nachricht fehlt |
| `title` | `text`, nullable | `title` |
| `variety` | `text`, nullable, `CHECK (variety in ('normal','calibration','functional','flowrate'))` | `variety`: Art der Session |
| `created_at` | `timestamptz`, nullable | `ts`, Zeit auf dem Laptop |
| `ts_received` | `timestamptz` | Eintreffen der `session`-Nachricht bzw. Anlegen des Platzhalters |

`CHECK (is_placeholder or (title is not null and variety is not null and created_at is not null))`: echte Sessions brauchen Titel, Art und Zeitpunkt.

`variety` ist eine Werteliste als `text` + `CHECK` wie alle anderen (ADR 0001, B4), kein PostgreSQL-`ENUM`. Einen Standardwert gibt es nicht: Die CLI muss die Art angeben; Platzhalter kennen sie noch nicht.

**Nicht übernommen:** `desc`, `setup` und `by` aus dem Schema. Beschreibung und Aufbau werden nicht gebraucht; welche Picos zu einer Session gehören, ergibt sich aus `runs.session_id`, eine Urheber-Spalte ist daher überflüssig. Seit `datenspec` v0.3.0 sind sie aus dem Schema entfernt.

**Platzhalter:** `runs`, `commands` und `annotations` verweisen per FK auf `sessions`. MQTT garantiert keine Reihenfolge über Topics hinweg, und die `session`-Nachricht kann fehlen. Trifft eine unbekannte `session_id` ein, legt `processor` (**angepasst durch ADR 0003**) deshalb eine Platzhalter-Session an (wie bei `boots` und `runs`); die `session`-Nachricht füllt sie später auf. Der FK wird sofort geprüft (nicht `DEFERRABLE`), `processor` legt den Platzhalter also vor dem verweisenden Datensatz an.

| Variante | Tradeoff |
|---|---|
| **FK + Platzhalter** ✅ | Jede `session_id` ist auflösbar, gleiches Muster wie `boots`/`runs`, Ingest blockiert nie. `title` kann in der DB nicht als Pflichtfeld erzwungen werden (nur per `CHECK` für echte Sessions); eine falsche UUID wird still zur Geister-Session. |
| Kein FK | Am einfachsten, `sessions` enthält nur echte Sessions. Verwaiste IDs sind möglich und nur per Abfrage auffindbar; weicht vom Rest des Designs ab. |
| zusätzlich `DEFERRABLE INITIALLY DEFERRED` | Würde Platzhalter im Normalbetrieb überflüssig machen, weil Session und Verweis meist im selben Batch landen. Verworfen: der Ingestor legt Platzhalter ohnehin an, ein zweiter Mechanismus bringt nur Komplexität. |

**Überwachung:** Platzhalter, die nach einer Frist (z. B. 1 h) noch `is_placeholder = true` sind, deuten auf eine verlorene Nachricht oder eine falsche UUID. Das gilt für `sessions`, `boots` und `runs` gleichermaßen; ein Grafana-Panel bzw. Alert zeigt sie an.

### `run_tags`

Aus `k = tag` (vom Laptop, ohne Pico-Header; seit `datenspec` v0.3.0, siehe [Schemaänderungen in v0.3.0](#schemaänderungen-in-datenspec-v030)). Die Tabelle ist eine **Historie**: jede Tag-Nachricht ist eine Zeile, nichts wird überschrieben.

| Spalte | Typ | Schema |
|---|---|---|
| `tag_id` | `uuid` PK | `id`, von der CLI erzeugt; verhindert Duplikate durch QoS 1 |
| `device_id` | `device_id_t NOT NULL` | `dev` |
| `run_id` | `integer NOT NULL`, `CHECK (run_id >= 0)` | `run` |
| `key` | `text NOT NULL` | `key` |
| `value` | `text NULL` | `value`; **`NULL` = Tag gelöscht** |
| `ts` | `timestamptz NOT NULL` | `ts`, Zeit auf dem Laptop; bestimmt die Reihenfolge |
| `ts_received` | `timestamptz NOT NULL` | |

- **Aktueller Stand** per View `run_tags_current`: pro `(device_id, run_id, key)` die Zeile mit dem neuesten `ts` (bei Gleichstand `ts_received`), davon nur die mit `value IS NOT NULL`. Weiterhin gilt: ein Wert pro Schlüssel.
- **Index** auf `(device_id, run_id, key, ts DESC)` für die View.
- **Kein Fremdschlüssel** auf `runs` (und `devices`). Ein Tag kann vor dem Start-Datensatz der Messreihe ankommen, und ein Platzhalter für die Messreihe ist nicht möglich, weil die Tag-Nachricht den Boot nicht kennt. Verwaiste Tags (z. B. vertippte Messreihen-ID) findet eine Abfrage `LEFT JOIN runs … WHERE runs.run_id IS NULL`, angezeigt im selben Grafana-Panel wie offene Platzhalter.
- **Rechte:** `processor` (**angepasst durch ADR 0003**) braucht nur `INSERT` (Duplikate per `ON CONFLICT (tag_id) DO NOTHING`), kein `UPDATE`.

| Entscheidung | Verworfen |
|---|---|
| Eigener Nachrichtentyp `tag` | Nur von Hand (kein Schreibweg über MQTT, keine Spur in `raw_messages`); Tags als Feld in `session` (Tags nur pro Session, nicht pro Messreihe) |
| Historie, aktueller Wert per View | Überschreiben (braucht `UPDATE`, alter Wert nur in `raw_messages`); erster Wert gewinnt (keine Korrektur möglich) |
| `value = null` löscht | `value` als Pflichtfeld, Löschen nur von Hand |
| Kein FK auf `runs` | `boot` in die Tag-Nachricht aufnehmen, damit Platzhalter möglich sind (CLI muss den Boot kennen); unbekannte Messreihe ablehnen (zu früher Tag geht verloren) |

### `annotations`

Aus `k = annotation` (vom Laptop, ohne Pico-Header).

| Spalte | Typ | Schema |
|---|---|---|
| `annotation_id` | `uuid` PK | `id`, von der CLI erzeugt; verhindert Duplikate durch QoS 1 |
| `ts` | `timestamptz` | `ts`, Zeitpunkt, auf den sich die Notiz bezieht |
| `text` | `text` | `text` |
| `device_id` | `text`, nullable, FK `devices` | `dev` |
| `run_id` | `integer`, nullable, **kein FK** auf `runs` | `run`, `CHECK (run_id is null or device_id is not null)` |
| `session_id` | `uuid`, nullable, FK `sessions` | `session` |
| `ts_received` | `timestamptz` | |

**Kein Fremdschlüssel auf `runs`:** Eine Notiz zu einer Messreihe kann vor deren Start-Datensatz ankommen, und ein Platzhalter ist unmöglich, weil die Nachricht den Boot nicht kennt (wie bei `run_tags`). Verwaiste Notizen zeigt dasselbe Grafana-Panel wie verwaiste Tags. Die FKs auf `devices` und `sessions` bleiben (für beide gibt es Platzhalter bzw. automatisches Anlegen). Verworfen: FK behalten (zu früh gesendete Notiz ginge verloren).

**Nur Zeitpunkt und Text.** Verworfen: Zeitbereich (`ts_end`) und Tags. Grafana könnte beides darstellen, das ist aber vorerst nicht nötig.

### `imports`

Eine Zeile pro importierter SD-Datei. Jede SD-Zeile in `raw_messages` verweist per `import_id` hierher.

**(angepasst durch ADR 0003)** Der SD-Importer legt die Zeile zusammen mit allen Zeilen der Datei in einer Transaktion an; den Endstatus setzt `processor`. `device_id` und die Zeilenzahlen außer `lines_total` sind entfallen und kommen per View `imports_summary` aus `raw_processing` ([ADR 0003, D](0003-ingest-elt.md#d-sd-import)).

| Spalte | Typ | Inhalt |
|---|---|---|
| `import_id` | `bigint generated always as identity` PK | |
| `file_hash` | `text NOT NULL UNIQUE`, `CHECK (file_hash ~ '^[0-9a-f]{64}$')` | SHA-256 des Inhalts als Hex, vergleichbar mit `sha256sum`; dieselbe Datei wird nicht zweimal importiert |
| `file_name` | `text NOT NULL` | Name beim Import |
| `archive_path` | `text NOT NULL` | Ablageort in `data/archive/`. **(angepasst durch ADR 0012)** relativ zu `data/archive/`: `<Importdatum>/<Hash-Präfix>_<Originalname>` |
| `imported_at` | `timestamptz NOT NULL DEFAULT now()` | |
| `status` | `text NOT NULL`, `CHECK (status in ('landed','complete','incomplete','failed'))` | siehe unten |
| `lines_total` | `integer NOT NULL DEFAULT 0`, `CHECK (>= 0)` | alle Zeilen der Datei. **(angepasst durch ADR 0012)** `line_no` der letzten angelandeten Zeile; leere Zeilen werden übersprungen, bei `failed` 0 |
| `error` | `text NULL`, `CHECK ((status = 'failed') = (error IS NOT NULL))` | **(ADR 0004)** lesbarer Grund bei `failed`; sonst `NULL` |

**Status:**

| Status | gesetzt von | Bedeutung |
|---|---|---|
| `landed` | SD-Importer | alle Zeilen in `raw_messages`, Verarbeitung ausstehend |
| `failed` | SD-Importer | Datei ließ sich gar nicht verarbeiten, keine Zeilen angelandet; Grund in `error`. **(angepasst durch ADR 0012)** nur bei „Datei leer“ (nach dem Überspringen leerer Zeilen bleibt nichts); eine unlesbare Datei hat keinen Hash und bekommt keine Zeile |
| `complete` | `processor` | alle Zeilen verarbeitet, Ende-Datensatz der Messreihe vorhanden, letzte Zeile nicht abgeschnitten |
| `incomplete` | `processor` | alle Zeilen verarbeitet, aber kein Ende-Datensatz oder letzte Zeile abgeschnitten (Stromausfall) |

**Zeilenzahlen** (View `imports_summary`): Anzahl der Zeilen eines Imports je `result` in `raw_processing`. `duplicate` heißt dort: Der Datensatz steht **mit `source = sd` bereits in der Datentabelle**, weil er schon aus einer anderen Datei importiert wurde (z. B. eine zweite, längere Kopie derselben Messreihe). **Kein Duplikat** ist ein Datensatz, der bereits per MQTT vorliegt: MQTT- und SD-Kopie haben unterschiedliche `source` und werden bewusst nebeneinander gespeichert.

**Messreihe und Pico:** Eine SD-Datei entspricht einer Messreihe. `imports` hat weder `run_id` noch `device_id`; beides ergibt sich über die Stand-Zeilen des Imports (`raw_messages.import_id` → `raw_processing`).

| Entscheidung | Verworfen |
|---|---|
| Messreihe nur ableiten | Spalte `run_id` in `imports`: direkte Abfrage, aber redundant zum Inhalt |
| `device_id` nur ableiten (**ADR 0003**) | von `processor` nachtragen (gespeicherte Ableitung); SD-Importer liest `dev` aus der ersten Zeile (parst doch wieder, zwei Schreiber auf `devices`) |
| `file_hash` als Hex-`text` | `bytea` (32 Byte): kompakter, in SQL nicht direkt lesbar |
| Zeilenzahlen per View (**ADR 0003**) | gespeichert in `lines_ok`, `lines_error`, `lines_duplicate`: nach einem Neuaufbau veraltet, passen nicht zu allen `result`-Werten |
| Grund bei `failed` als `error text` (**ADR 0004**) | nur im Log (flüchtig; die Datei lässt sich wegen `file_hash UNIQUE` nicht erneut importieren); zusätzlich `error_code` |

**Rechte:** Der SD-Importer (Rolle `ingestor`) braucht nur `INSERT`: Er legt die Zeile gleich mit `landed` oder `failed` (samt `error`) an. `processor` bekommt `UPDATE (status)`.

### `clock_corrections`

Kopie der Korrekturparameter aus der Ergebnis-DB, ein Abschnitt pro Zeitraum zwischen zwei Synchronisationen. Die View wendet pro Abschnitt die neueste `analysis_version` an.

**(angepasst durch ADR 0003)** `evaluator` füllt die Tabelle per periodischem Abgleich mit der Ergebnis-DB; Boots, die es noch nicht gibt, versucht er beim nächsten Lauf erneut. Beim Neuaufbau wird sie im selben `TRUNCATE` wie `boots` mitgeleert und so wieder gefüllt ([ADR 0003, F3](0003-ingest-elt.md#f3-clock_corrections-abgleich-durch-evaluator)).

| Spalte | Typ | Inhalt |
|---|---|---|
| `device_id`, `boot_id` | FK `boots` | |
| `up_from_ms`, `up_to_ms` | `bigint`; `up_to_ms` nullable, `CHECK (up_to_ms > up_from_ms)` | gültiger `uptime`-Bereich; `up_to_ms = NULL` = offener letzter Abschnitt bis zum Boot-Ende |
| `offset_ms` | `double precision` | C in `Wall-Clock = up + C` |
| `drift_ppm` | `double precision`, nullable | falls das Modell Drift schätzt |
| `uncertainty_ms` | `double precision` | Breite des Intervalls für C |
| `correction_version` | `integer NOT NULL`, `CHECK (> 0)` | Version des Korrekturverfahrens, aufsteigend; bestimmt, welche Korrektur gilt |
| `analysis_version` | `text` | Version der Auswertung inkl. Git-Commit, zur Nachvollziehbarkeit |
| `computed_at` | `timestamptz` | |

PK `(device_id, boot_id, correction_version, up_from_ms)`. Eine `correction_version` beschreibt die vollständige Aufteilung eines Boots in Abschnitte.

**Welche Korrektur gilt:** pro Boot die **höchste** `correction_version` (View `clock_corrections_current`). Dafür gibt es die eigene, ganzzahlige Spalte: `analysis_version` ist Text, und Versionsnummern sortieren alphabetisch falsch (`'0.10.0' < '0.9.0'`). Verworfen: die zuletzt berechnete Korrektur (`computed_at`), weil eine erneut berechnete alte Version sonst wieder gewinnen würde. Die Ergebnis-DB muss dieselbe `correction_version` führen.

## Views (`005`)

| View | Inhalt |
|---|---|
| `devices_current` | pro Pico: Stammdaten (mit `device_notes`, **ADR 0003**), letzter echter Boot (`device_name`, `fw`), `last_seen` (neuester Empfang in `raw_messages`), `status` (letzter Eintrag in `device_status`, auch retained, weil der retained Wert den aktuellen Zustand zeigt) und `status_since` (letzter echter Wechsel, ohne retained) |
| `run_tags_current` | pro `(device_id, run_id, key)` der Eintrag mit dem neuesten `ts`, gelöschte Tags ausgeblendet |
| `alerts_current` | pro `(device_id, alert_id)` der letzte Zustand |
| `clock_corrections_current` | pro Boot die Abschnitte der höchsten `correction_version` |
| `measurements_corrected`, `tcs_captures_corrected`, `errors_corrected`, `logs_corrected` | alle Spalten der Tabelle plus `ts_corrected` und `correction_version`; `ts_corrected = Wall-Clock bei (uptime_ms + offset_ms + drift_ppm · 10⁻⁶ · (uptime_ms − up_from_ms))`, leer ohne Korrektur |
| `open_placeholders` | offene Platzhalter in `boots`, `runs`, `sessions` (`kind = placeholder`) und verwaiste `run_tags`/`annotations` ohne Messreihe (`kind = orphan`), mit `since`; die Frist setzt Grafana. **(ADR 0003)** Zusätzlich verwaiste `device_notes`/`run_notes` |
| `runs_current` | **(ADR 0003)** `runs` plus `run_notes` und `effective_state` (`finished` / `aborted` / `overdue` / `running`, siehe [ADR 0003, G](0003-ingest-elt.md#g-ende-einer-messreihe-aborted-und-overdue-berechnet)); Kulanzzeit 20 min fest in der View |
| `processing_backlog` | **(ADR 0003)** Nachrichten in `raw_messages` ohne Zeile in `raw_processing`, mit Alter; Grundlage für den Verzugs-Alarm |
| `processing_anomalies` | **(ADR 0003)** Stand-Zeilen ohne Original sowie Verstöße gegen die Regeln für `duplicate_of` (andere `source`, Kette, Verweis auf sich selbst) |
| `imports_summary` | **(ADR 0003)** pro Import `imports` plus abgeleitete `device_id` und Zeilenzahlen je `result` |
| `ingest_connections` | **(ADR 0004)** Verbindungsintervalle des MQTT-Ingests aus `ingest_events`, mit Art des Endes (`disconnected`, `crash`, `lost`) und Grenzen bei unbekanntem Ende ([ADR 0004, G3](0004-logging.md#g3-view-ingest_connections)) |

Entscheidungen: `last_seen` aus `raw_messages` (verworfen: `telemetry`, nur alle ~60 s); korrigierte Zeit für `measurements`, `tcs_captures`, `errors`, `logs` (verworfen: `telemetry` und die übrigen Ereignistabellen); `alerts_current` aufgenommen. Die Views laufen mit den Rechten von `migrator`; die Default Privileges aus `001` geben sie für die lesenden Rollen frei.

## Indizes der Ereignistabellen (`004`)

| Tabelle | Index | Wofür |
|---|---|---|
| `logs`, `errors` | `(device_id, ts_device DESC)` | Verlauf pro Pico |
| `alerts` | `(device_id, alert_id, ts_device DESC)` | aktueller Zustand jedes Alarms, Grafana-Alarmregeln |
| `device_status` | `(device_id, ts_received DESC)` | aktueller Online-Status |
| `command_acks` | kein eigener: `UNIQUE (cmd_id, device_id, source)` beginnt mit `cmd_id` und deckt die Abfrage ab | alle Acks zu einem Befehl |

## Schemaänderungen v1 → v2

Das Schema wird im Firmware-Repo aus Pydantic-Modellen erzeugt. Für diese Entscheidungen wurde es auf `v2` angehoben (brechende Änderungen, `v` = 2). Mit `v1` wurden nie Daten erzeugt; der Parser liest nur `v2`.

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

## Schemaänderungen in `datenspec` v0.3.0

Umgesetzt im Schema-Repo, gesammelt in [`docs/spec-aenderungen.md`](../spec-aenderungen.md). Weil es noch keine Daten mit `v2` gab, wurde `v2` direkt geändert; `v` bleibt 2.

| # | Änderung | Grund |
|---|---|---|
| 1 | Neuer Typ `tag` (vom Laptop, ohne Pico-Header): `v`, `k = "tag"`, `id` (UUID), `dev` (16 Hex), `run` (integer ≥ 0), `key` (`^[a-z0-9_]+$`), `value` (string oder `null` = löschen), `ts` (number, Unix-Sekunden) | `run_tags` |
| 2 | Neues Topic `thesis/laptop/tag` (QoS 1, nicht retained, Sender Laptop, Empfänger Pipeline) | Namensregel: Laptop-Nachrichten an die Pipeline tragen den Absender im Namen |
| 3 | `session`: Pflichtfeld `variety` (`normal`, `calibration`, `functional`, `flowrate`); `desc`, `setup`, `by` entfernt | `sessions.variety`; nicht gespeicherte Felder |
| 4 | Konsistenzregeln wie in der DB: `info.sd.free ≤ info.sd.total`, `tele.buf.fill ≤ tele.buf.cap`, `tele.ntp.last_up ≤ up`, `peak_nm = null` für die vis-LED; Start und Ende einer Messreihe im selben Boot (dokumentiert, nicht prüfbar) | `CHECK`s in `boots`, `telemetry`, `runs` |

Zusätzlich im Schema, ohne Gegenstück in der DB: `info.ds18b20.rom` ist genau dann gesetzt, wenn `sensors.ds18b20` wahr ist. `info.leds[].pin` bleibt im Schema und wird in `boots.led_*_pin` gespeichert.

## Schemaänderungen in `datenspec` v0.4.0

Messprofile, im Schema-Repo umgesetzt (nicht aus [`docs/spec-aenderungen.md`](../spec-aenderungen.md)). Wieder ohne Daten, daher `v2` direkt geändert; `v` bleibt 2. Die Migrationen `002`, `004` und `006` wurden direkt angepasst (2026-10-18).

| # | Änderung | DB |
|---|---|---|
| 1 | `cmd start`: Pflichtfeld `profile` (Name `^[a-z0-9_]+$` oder `null` = Standardprofil); bei `stop` immer `null`. Ein unbekanntes Profil beantwortet der Pico mit `ack rejected` | `commands.profile`, `CHECK`: bei `stop` `NULL` |
| 2 | `run` Start: Pflichtfelder `profile` (tatsächlich genutzt, nie `null`) und `cfg` (`sample_interval_ms`, `capture.sequence` mit genau einem `dark`, `capture.settle_ms`, `capture.on_ms`) | `runs.profile`, `runs.sample_interval_ms`, `runs.capture_*`; Pflicht in `runs_start_complete` |
| 3 | `info`: `sys.sample_interval_ms` und `capture` entfernt; neue Pflichtgruppe `profiles` (`names`, `default`) | Spalten aus `boots` entfernt (auch aus `boots_info_complete`); `profiles` nicht gespeichert |

Messintervall und Ablauf eines TCS3448-Zyklus gehören damit zur Messreihe, nicht mehr zum Boot: Ein Pico kann innerhalb eines Boots Messreihen mit verschiedenen Profilen fahren.

## Schemaänderungen in `datenspec` v0.5.0 (Submodul v0.5.5)

Alarme außerhalb von Messreihen und Gain-Regelung je Messreihe, im Schema-Repo umgesetzt. Wieder ohne Daten, daher `v2` direkt geändert; `v` bleibt 2. v0.5.5 ist nur ein Versionssprung ohne Änderung an Schema und Modellen. Die Migrationen `002`, `004` und `006` wurden direkt angepasst (2026-10-18).

| # | Änderung | DB |
|---|---|---|
| 1 | `alert`: `ref_seq` darf `null` sein, genau dann, wenn `run` `null` ist; der Pico prüft seine Alarme auch außerhalb von Messreihen | `alerts.ref_seq` nullable, `CHECK alerts_ref_seq_in_run` |
| 2 | `run` Start: Pflichtgruppe `cfg.capture.gain_control` mit `mode` (`fixed`, `ams`, `dark`) und `stages` (Gain-Indizes 0…12, streng aufsteigend, mindestens zwei; `null` genau bei `fixed`). Jeder `gain` einer geregelten Messreihe ist eine ihrer Stufen | `runs.gain_mode`, `runs.gain_stages`; `gain_mode` Pflicht in `runs_start_complete`, `CHECK runs_gain_stages_mode` |
| 3 | `info`: `tcs3448.agc` heißt jetzt „die aktive Messreihe regelt den Gain“ (`mode` ≠ `fixed`), außerhalb einer Messreihe `false` | `boots.tcs_agc` unverändert; da `info` beim Boot kommt, ist es dort meist `false`. Maßgeblich für eine Messreihe ist `runs.gain_mode` |

Streng aufsteigend und „mindestens zwei Stufen“ prüft nur die Spec beim Parsen, nicht die DB (wie „genau ein `dark`“ in `capture_sequence`).

## Schemaänderungen in `datenspec` v0.6.0 (Schema `v3`)

Timing je Aufnahme, Dunkelpausen und gated Aufnahmen (Integration im Dunkeln nach dem Puls, für Nachleuchten wie verzögerte Chlorophyll-Fluoreszenz). Firmware 1.0.0 hat schon `v2` geschrieben, daher steigt `v` auf 3. `data` und `run`-Start verlangen `v` = 3; alle anderen Typen (auch `run`-Ende) nehmen `v` 2 und 3. `v2`-`data` und -`run`-Starts lehnt die Pipeline ab (`error`/`schema`); lesbar wären sie nur mit `datenspec` 0.5.5.

Die Roh-DB wurde dafür geleert und die Migrationen `002`, `003` und `006` direkt angepasst (2026-10-30).

| # | Änderung | DB |
|---|---|---|
| 1 | `run` Start und Profildatei: `cfg.capture.sequence`, `settle_ms`, `on_ms` entfallen; neu `cfg.capture.captures`, je Schritt `ill`, `gap_ms`, `settle_ms`, `delay_ms`, `on_ms` | `runs.capture_sequence`, `capture_settle_ms`, `capture_on_ms` entfallen (auch in `runs_start_complete` und den Rechten); neue Tabelle [`run_captures`](#run_captures) |
| 2 | `data`: Pflichtfeld `m.tcs3448[].gated`; die Aufnahmen folgen der Reihenfolge von `cfg.capture.captures` | `tcs_captures.gated`, `CHECK tcs_captures_dark_not_gated` |
| 3 | `v` = 3 in jedem Datensatz der Firmware; Befehle der Pipeline (`cmd`) gehen mit `v` = 3 raus (`datenspec.SCHEMA_VERSION`) | `raw_processing.schema_version` zeigt 3 |

## Schemaänderungen in `datenspec` v1.0.0 (Schema `v3`, direkt geändert)

Mehrere Dunkelaufnahmen je Zyklus: Ein Dunkelwert passt nur zu Gain und Integration der Aufnahme, der er dient, z. B. `nir` lang und `blue`/`vis` kurz integriert. Noch kein Gerät hat `v3` geschrieben, daher bleibt `v` = 3. Alles, was unter 0.6.0 gültig war, bleibt gültig.

Die Roh-DB wurde dafür **ein letztes Mal** geleert und die Migration `002` direkt angepasst (2026-10-30). Ab jetzt gibt es echte Daten: Schemaänderungen nur noch als neue Vorwärts-Migration.

| # | Änderung | DB |
|---|---|---|
| 1 | `run` Start und Profildatei: `cfg.capture.captures` braucht mindestens ein `dark` statt genau eines; gated Schritte zählen weiter nicht als `dark` | Unique-Index `run_captures_one_dark` entfällt |
| 2 | `data`: `m.tcs3448` braucht mindestens ein `dark` statt genau eines | keine Änderung |
| 3 | `gain_control.mode = dark`: Gain jeder beleuchteten Aufnahme aus dem letzten `dark` davor im Zyklus | keine Änderung |

## Offene Punkte

- Umrechnung der TCS3448-Rohcounts (Normierung auf Gain und Integrationszeit, Kalibrierung): Parameter voraussichtlich in der Ergebnis-DB, mit dem Entwurf der Ergebnis-DB klären
