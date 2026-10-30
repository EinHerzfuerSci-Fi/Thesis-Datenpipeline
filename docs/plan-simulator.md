# Plan: Pico-Simulator für Tests der Pipeline

Stand: 2026-10-06 (§4–§7 und Schritt 3 für den `processor` ergänzt, siehe [`plan-processor.md`](plan-processor.md))
Status: Schritte 0–5 umgesetzt (SD-Karte mit geratenem Format seit 2026-10-22, ADR 0012 F), siehe [Abschnitt 10](#10-umsetzung-in-schritten)
Basis: `datenspec` v0.3.0, JSON-Schemas in [`external/Thesis-Datenspec/schemas/`](../external/Thesis-Datenspec/schemas/) (Nachrichten tragen `v` = 2), Ingest nach [ADR 0003](adr/0003-ingest-elt.md)

## 1. Ziel

Der Simulator ersetzt beliebig viele Raspberry Pi Picos, damit sich MQTT-Ingestor, SD-Importer, `processor` und Auswertung ohne Hardware entwickeln und automatisch testen lassen.

| Anforderung | Begründung |
|---|---|
| **Spec-treu**: jede Nachricht wird gegen `external/Thesis-Datenspec/schemas/` geprüft (streng: unbekannte Schlüssel sind Fehler) | Der Simulator testet die Pipeline, nicht seine eigene Lesart des Schemas |
| **Beide Wege**: MQTT live und SD-Karte als JSONL | Abgleich MQTT ↔ SD ist Kern der Auswertung. **SD folgt erst, wenn die Firmware das Dateiformat festlegt.** |
| **Deterministisch**: gleicher Seed → byte-gleiche Ausgabe | reproduzierbare Tests, Golden Files |
| **Bekannte Wahrheit**: der Simulator protokolliert, was er erzeugt und welche Fehler er eingebaut hat (Manifest) | Orakel für Integrationstests; wahre Uhr-Offsets erlauben, die Zeitkorrektur der Auswertung zu bewerten |
| **Gezielte Fehler**: Verluste, Duplikate, Konflikte, Neustarts, kaputte Zeilen … | jeder `result`/`error_stage` aus ADR 0003 C1/C2 muss erzeugbar sein |
| **Mehrere Picos gleichzeitig**, jeder mit eigenem MQTT-Client (Client-ID `pico-<dev>`, eigener Last Will) | Randbedingung aus `architecture.md` §1; der Broker sieht dieselben Verbindungen wie mit echten Picos |
| **Nur auf dem Host**, gegen den freigegebenen Port 1883 | kein eigener Compose-Dienst |
| **Reagiert auf Befehle** (`cmd` → `ack`, `run`) | Steuerung vom Laptop (§4.3) testbar, auch manuell mit der echten CLI |

Nicht-Ziel: MicroPython-Firmware emulieren. Der Simulator ist normales CPython und modelliert nur das von außen sichtbare Verhalten.

## 2. Ablage im Repo

| Variante | Tradeoff |
|---|---|
| **uv-Workspace-Mitglied `simulator/` (Paket `picosim`)** ✅ | Passt zur vorgesehenen Repo-Struktur (`architecture.md` §9); nur in der Dev-Gruppe, landet also nicht im Docker-Image (`--no-default-groups`); eigener Namensraum, keine Abhängigkeit von `pipeline`. Kostet einen Eintrag `[tool.uv.workspace]` und eine zweite `pyproject.toml`. |
| `src/pipeline/simulator/` | Kein Workspace nötig. Testcode im Produktiv-Image; Versuchung, Code der Pipeline (Parser, Mapping) mitzubenutzen, wodurch der Simulator Fehler der Pipeline nicht mehr findet. |
| lose Skripte unter `simulator/` | Am wenigsten Aufwand. Nicht importierbar aus `tests/`, kein CLI, kein Typcheck. |

**Regel:** `picosim` importiert weder aus `pipeline` noch aus `datenspec`. Er baut die Nachrichten selbst; die Tests prüfen sie gegen `external/Thesis-Datenspec/schemas/` (`jsonschema`) und die Topics gegen `datenspec.topics`, sobald `datenspec` installiert ist.

Das Docker-Image enthält `picosim` nicht. uv braucht für `uv sync --locked` aber die `pyproject.toml` jedes Workspace-Mitglieds; deshalb kopiert das Dockerfile `simulator/pyproject.toml` mit, `.dockerignore` lässt nur diese Datei aus `simulator/` durch.

```
simulator/
├── pyproject.toml                 Paket picosim, Abhängigkeiten: paho-mqtt, typer
├── src/picosim/
│   ├── __main__.py                CLI (typer): list, run, listen
│   ├── clock.py                   Pico-Uhr (up, Drift, NTP-Versatz C, ts)
│   ├── scheduler.py               Ereignisschleife, Tempo realtime/fast/instant
│   ├── device.py                  SimPico: Zustandsautomat, Zähler, Datensätze, Befehle
│   ├── flash.py                   persistente Zähler (boot, run), Sperre des state-dir
│   ├── sensors.py                 DHT22, DS18B20, TCS3448 als Signalmodelle
│   ├── bus.py                     MQTT (ein Client pro Pico und Laptop) und Bus im Prozess
│   ├── laptop.py                  cmd, session, annotation, tag
│   ├── manifest.py                Wahrheit: Boots, Uhren, Messreihen, gesendete Nachrichten
│   ├── topics.py                  Topic-Templates (Kopie aus datenspec.topics)
│   ├── world.py                   Aufbau, run_scenario, listen
│   └── scenarios/                 Registry und Katalog (Python)
└── tests/                         Schema, Invarianten, Verhalten, MQTT (integration)
```

In der Haupt-`pyproject.toml`: `[tool.uv.workspace]`, `picosim = { workspace = true }` unter `[tool.uv.sources]`, `picosim` und `jsonschema` in der Gruppe `dev`, `simulator/tests` in `testpaths`.

`faults.py` (Schritt 3) ist seit 2026-10-06 da, `sd.py` (`SdSink`, Schritt 5) seit 2026-10-22 mit geratenem Dateiformat (ADR 0012, F).

## 3. Modell eines simulierten Picos

### 3.1 Zeit

Zwei Uhren, strikt getrennt:

| Uhr | Bedeutung | Im Simulator |
|---|---|---|
| **Simulationszeit** `t_sim` | „wahre“ Wall-Clock-Zeit der simulierten Welt | eine Ereignisschleife für alle Picos (`scheduler.py`) |
| **Pico-Uhr** | `up` = Sekunden seit Boot (ms-Auflösung, monoton); `ts` = `floor(up + C)` nach NTP-Sync, sonst `null` | pro Pico: Boot-Zeitpunkt, Versatz `C`, Drift in ppm |

- Die RTC driftet mit konfigurierbarem ppm-Wert (Standard ±20 ppm, Seed-abhängig). Ein NTP-Sync korrigiert `C`; `tele.ntp.last_up` und `last_corr` werden daraus exakt gesetzt. Damit gilt `ntp.last_up ≤ up` automatisch.
- Vor dem ersten Sync ist `ts = null` (Szenario „unsynchronisierter Start“).
- Das Manifest enthält den **wahren** Versatz pro Sync-Abschnitt. Die Auswertung kann ihre Zeitkorrektur dagegen prüfen (Fehler in ms).

**Geschwindigkeit** (`--speed`):

| Modus | Verhalten | Einsatz |
|---|---|---|
| `realtime` (1×) | `t_sim` = Wall-Clock | manuelle Tests mit Grafana, Latenz-Messung, `overdue`-Frist |
| `fast` (N×) | `t_sim` läuft N-mal schneller, Start = jetzt | Integrationstests mit Live-Ablauf |
| `instant` | keine Wartezeit, `t_sim` beginnt in der Vergangenheit (`jetzt − Dauer`) | SD-Dateien erzeugen, Massendaten, Soak-Tests |

Folge, die Tests kennen müssen: Bei `fast` und `instant` passt `ts_received` der Pipeline nicht zur simulierten Zeit. Latenz-Auswertungen und die `overdue`-Frist (`created_at` + Dauer + 20 min, ADR 0003 G) lassen sich nur mit `realtime` sinnvoll prüfen; dafür kurze Messreihen (z. B. `dur` = 10 s).

### 3.2 Zustand und Zähler

`SimPico` bildet nach, was die Spec vorgibt:

- `dev`: 16 Hex-Zeichen, aus dem Seed abgeleitet (stabil über Läufe).
- `boot`, `run`: in `flash.py` persistent (JSON-Datei pro Pico in `--state-dir`, Standard `.picosim/`), damit ein simulierter Neustart oder ein zweiter Lauf weiterzählt. Ein `state-dir` kann nur ein Prozess gleichzeitig benutzen; zwei Prozesse mit denselben Picos würden sich sonst am Broker gegenseitig trennen (gleiche Client-ID).
- `seq` **pro Typ**: `data` pro Messreihe ab 0, alle anderen Typen pro Boot (`architecture.md` §3).
- Zustände `idle` ↔ `running`; höchstens eine laufende Messreihe.
- Ein Neustart beendet eine laufende Messreihe **ohne** Ende-Datensatz (→ `effective_state = aborted` in `runs_current`).

**Ablauf pro Boot:** `status: online` (retained) → `info` (retained, `seq` 0) → periodisch `tele` (Standard 60 s) und `log` → bei Start `run/start`, dann `data` im Takt `info.sys.sample_interval_ms` → `run/end` mit `n_data` und `reason` (`duration`, `manual`, `error`).

### 3.3 Befehle

| Eingang | Reaktion |
|---|---|
| `cmd start`, `idle` | `ack ok` (Header-`run` = neue Messreihe), `run/start` mit `cmd_id`, `session`, `dur` (`null` → Standarddauer aus der Konfiguration) |
| `cmd start`, `running` | `ack rejected` mit `msg` |
| `cmd stop`, passende `run` | `run/end` mit `reason = manual`, `cmd_id`; `ack ok` |
| `cmd stop`, falsche `run` | `ack rejected` |
| `thesis/all/cmd` | jeder Pico antwortet mit eigenem `ack` |

Zusätzlich können Szenarien Messreihen ohne Befehl starten (`cmd_id = null`, wie ein Taster am Gerät).

### 3.4 Sensoren

Deterministische Signalmodelle mit Rauschen aus dem Seed (`numpy.random.Generator`), Werte immer innerhalb der Schema-Grenzen:

- **DHT22**: `t` in °C (langsame Sinus-Drift um 22 °C + Rauschen), `rh` als Anteil 0…1 (nicht Prozent).
- **DS18B20**: ein Eintrag unter der ROM-ID aus `info.ds18b20.rom`; optional der Einschaltwert 85,0 °C (verdächtig, aber gültig) und `null` bei Fehlmessung.
- **TCS3448**: eine Messung pro Schritt in `cfg.capture.captures` (`dark`, `nir`, `blue`, `vis`; Spec 0.6.0), `dt` aus `gap_ms`/`settle_ms`/`delay_ms` und der Integration bzw. `on_ms` der Schritte davor; gated Schritte (`delay_ms > 0`) sehen nur Nachleuchten (F7/F8, exponentiell mit `delay_ms`), Gain 0…12, `atime`/`astep`, Rohcounts ≤ min(65535, (atime+1)·(astep+1)), `sat` bei Vollausschlag, LED-Duty passend zur Beleuchtung.
- **Ausfall**: Sensor als Ganzes `null` (DHT22, DS18B20, TCS3448 einzeln), auch passend zu `info.sensors`.

**Alarme**: Schwellwerte mit Hysterese auf DHT22-Temperatur und -Feuchte erzeugen `alert` (`raised`/`cleared`, `ref_seq` = auslösender `data`-Datensatz) auf `thesis/<dev>/alert/<id>`, retained.

### 3.5 Telemetrie

`tele` mit plausiblen, konsistenten Werten: `mem_free`, `cpu_temp`, `wlan` (RSSI, `null` bei getrenntem WLAN), `mqtt` (Zähler `pub_ok`/`pub_fail`/`reconnects` passen zu den Fehlern des Szenarios), `sd`, `buf` (`fill ≤ cap`, steigt während eines MQTT-Ausfalls), `ntp` (`null` bis zum ersten Sync).

## 4. Ausgänge (Sinks)

Jeder Datensatz entsteht einmal als `dict` nach dem Schema (`picosim` baut ihn selbst, ohne `datenspec`, siehe §2) und wird an alle aktiven Sinks gegeben. Fehlerinjektion sitzt **zwischen** Modell und Sink, damit ein Fehler gezielt nur einen Weg trifft (z. B. Verlust nur bei MQTT).

| Sink | Verhalten |
|---|---|
| `MemoryBus` | sammelt `(topic, payload_bytes, source, t_sim)`; für Unit-Tests ohne Broker und DB, z. B. als Eingabe für `processor` als reine Funktion über `raw_messages` (ADR 0003 A) |
| `MqttBus` | paho-mqtt v2, MQTT 3.1.1, **ein eigener Client pro Pico** (`pico-<dev>`) und einer für den Laptop; QoS 1, persistente Session (abschaltbar mit `--clean-session`), Last Will `status: offline` (retained). Ausschalten schließt den Socket ohne DISCONNECT, damit der Broker den Last Will wirklich veröffentlicht. Bei einem Verbindungsabbruch hält paho die QoS-1-Nachrichten und sendet sie nach. |
| `SdSink` | **(angepasst durch ADR 0012)** `sd.py`: mit `--sd-dir` bzw. `run_scenario(sd_dir=…)` schreibt jeder Pico seine Datensätze **vor** den MQTT-Störungen als JSONL, eine Datei je Boot `<dev>/boot_<NNNN>.jsonl` (Option `sd_split="run"`: Datensätze einer Messreihe in `run_<NNNN>.jsonl`). Das Format ist geraten, bis die Firmware es festlegt; `tele.sd.state` meldet dann `CONNECTED`, `info.sd` bleibt `null`. Eigene Störungen (§6) wirken auf die Datei; das Manifest beschreibt jede Datei mit erwartetem Ergebnis je Zeile und Import-Status. Nur temporäre Ordner, nie `data/` (ADR 0012, F1). |

## 5. Laptop-Seite

`laptop.py` erzeugt `cmd`, `session` (mit `variety`), `annotation` und `tag` nach dem Schema (ohne `datenspec`, siehe §2) und sendet sie auf die Laptop-Topics. Damit sind Szenarien wie „Session mit drei Picos starten, Tag setzen, einen Pico manuell stoppen“ vollständig simulierbar, bevor die Laptop-CLI (`src/pipeline/control/`) existiert. Sobald es sie gibt, laufen Integrationstests zusätzlich mit der echten CLI gegen simulierte Picos (`picosim listen`).

## 6. Fehlerinjektion

**Stand (2026-10-22):** alle Zeilen sind umgesetzt; die SD-Zeilen seit Schritt 5 (`sd_power_loss`, `lost_end_then_sd`) mit geratenem Dateiformat. Retained-Neuzustellungen beim Reconnect des Ingestors erzeugt nicht der Simulator, sondern der Test (Ingestor neu starten); `Manifest.retained_last()` liefert, was der Broker dann erneut zustellt.

Deklarativ pro Szenario, jede Störung landet mit dem erwarteten Ergebnis im Manifest.

| Störung | Weg | Erwartung in der Pipeline |
|---|---|---|
| Nachricht verloren (Einzelne, Bereich, Rate) | MQTT | Lücke in `measurements.seq` (MQTT), SD vollständig |
| QoS-1-Wiederholung (gleiche Bytes, `dup`-Flag) | MQTT | `duplicate` |
| Retained-Neuzustellung (`info`, `alert`) beim Reconnect des Ingestors | MQTT | `duplicate` |
| Retained-Neuzustellung von `status` | MQTT | `ok`, weitere Zeile in `device_status` mit `mqtt_retained = true` (`status` hat keinen Schlüssel) |
| Broker-Ausfall mit Pufferung, Nachsenden in Reihenfolge oder vertauscht | MQTT | alle `ok`, `buf.fill` steigt, `mqtt.reconnects` zählt; kommt das Ende vor dem Start, füllt der Start den beendeten Platzhalter (`run_events` `finished → finished`) |
| Verbindungsabbruch ohne Disconnect | MQTT | Last Will → `device_status = offline` |
| gleicher Schlüssel, anderer Inhalt (doppelt vergebenes `seq`) | beide | `conflict` |
| zweite, längere SD-Kopie derselben Messreihe (`earlier_copy`) | SD | überlappende Zeilen `duplicate`, Rest `ok` |
| abgeschnittene letzte Zeile (Stromausfall, `truncate_last_line`) | SD | `error`/`json`, Import `incomplete` |
| Nullbytes / ungültiges UTF-8 am Dateiende (`nul_tail`, `garbage_line`) | SD | **(angepasst durch ADR 0012)** NUL-Block nach einem `\n`: Zeile wird übersprungen (nicht angelandet, `pipeline_sd_lines_skipped_total`); NUL-Block an der letzten Zeile bzw. ungültiges UTF-8: `decode_note` gesetzt, bei ungültigem UTF-8 außerdem `error`/`json` |
| kaputtes JSON mitten in der Datei | beide | `error`/`json` |
| gültiges JSON, Schema verletzt (z. B. `rh` = 55 statt 0,55) | beide | `error`/`schema` |
| `dev` im Topic ≠ `dev` im Payload | MQTT | `error`/`mapping` |
| `k` im Payload passt nicht zum Topic; `alarm_id` im Topic ≠ `id` im Payload | MQTT | `error`/`mapping` |
| unbekanntes Topic unter `thesis/` | MQTT | `ignored` |
| Neustart während einer Messreihe | beide | kein Ende, `runs_current.effective_state = aborted` |
| Ende geht per MQTT verloren, liegt auf SD | MQTT | erst `overdue`/`aborted`, nach SD-Import `finished` |
| Start geht verloren | MQTT | Platzhalter-Messreihe, SD-Import ergänzt |
| Start-Datensatz bzw. Befehl mit unbekannter `session` | beide | Platzhalter in `sessions` |
| Start ohne NTP-Sync, später Sync mit Sprung | beide | `ts_quality = estimated`, dann `synced` |
| Sensor-Ausfall, DS18B20 85,0 °C, Sättigung TCS3448 | beide | `ok`, Werte `null` bzw. markiert |
| `run` aus einem früheren Boot im Header (Firmware-Fehler nach Neustart) | MQTT | `error`/`mapping` (`run_boot_mismatch`) |
| DS18B20-Schlüssel in `data` ≠ `info.ds18b20.rom` | MQTT | `error`/`mapping` (`ds18b20_rom_mismatch`); fehlt `info` vorher, `ok` |
| zweites Ack zum selben Befehl mit neuer `seq` | MQTT | `error`/`db` (`UNIQUE (cmd_id, device_id, source)`) |
| Ende mit kleinerem `up` als der Start | MQTT | `error`/`db` (`runs_end_after_start`) |
| zweite `info` desselben Boots mit anderer `seq` | MQTT | nach `plan-processor.md` O5 (Empfehlung `conflict`) |
| Notiz (`annotation`) zu einem Pico, der nie gesendet hat | MQTT | `ok`, neue Zeile in `devices` |
| `status` mit anderem Inhalt als `online`/`offline` | MQTT | `error`/`schema` |

Die Bausteine von `picosim` erzeugen nur spec-treue Nachrichten. `faults.py` verändert deshalb das `dict` bzw. die Bytes **nach** der Erzeugung; Störungen, die einen Zustand des Picos brauchen (`run` über einen Neustart, falsche ROM), setzt es am Gerät.

**Umfang von Schritt 3** (entschieden 2026-10-06, `plan-processor.md` P16): alle Zeilen mit Weg MQTT oder beide, einschließlich der Fälle aus dem `processor`-Plan (`run` aus früherem Boot, ROM, zweites Ack, Ende vor Start, zweite `info`, Notiz zu unbekanntem Pico, falscher `status`). Zeilen nur mit Weg SD warten auf die Firmware; der `processor` testet sie mit Buildern.

**Unter den Broker-ACLs** (ADR 0007, `MQTT_AUTH=on`) darf ein Pico nur seine eigenen Topics beschreiben: Das unbekannte Topic aus `garbage` verwirft der Broker dann still, es kommt nur bei `MQTT_AUTH=off` an. `dev` im Payload ≠ `dev` im Topic wird deshalb über den Payload erzeugt, nicht über ein fremdes Topic.

## 7. Manifest (Testorakel)

Nach jedem Lauf schreibt der Simulator ein Manifest (JSON mit `--manifest`, zusätzlich als Python-Objekt für pytest). **Stand:** Picos, Boots mit Uhrparametern und Synchronisationen, Messreihen mit `n_data` und Endgrund (bzw. `null` bei Abbruch), die erzeugten (`generated`) und gesendeten Nachrichten (`sent`, je mit erwartetem `result`/`error_stage`/`error_code` aus `plan-processor.md`), verlorene Nachrichten (`lost`) und die Störungen, die gegriffen haben (`faults`). Die JSON-Fassung enthält die Zählungen je Ergebnis; `--dump` schreibt die Erwartung je Nachricht mit.

Zielumfang:

- Picos mit `dev`, Boots, Messreihen (`run`, `dur`, `session`, `cmd_id`, `n_data`, `end_reason` oder „kein Ende“)
- pro Weg die gesendeten Schlüssel je Typ (`(dev, run, seq)` bzw. `(dev, boot, k, seq)`), getrennt nach MQTT und SD
- jede Störung mit betroffenen Schlüsseln und erwartetem `result`/`error_stage`
- erwarteter `effective_state` und Import-Status pro SD-Datei
- wahre Uhrparameter pro Pico und Sync-Abschnitt (`C`, Drift)

Ein Hilfsmodul unter `tests/` (`assert_db_matches_manifest`) vergleicht Manifest und Rohdaten-DB (`raw_processing`, `measurements`, `runs_current`, `imports_summary` …). Es gehört zu den Tests, nicht zu `picosim`, weil es das DB-Schema kennt.

## 8. Tests

### 8.1 Tests des Simulators selbst (`simulator/tests/`) ✅

- Jede erzeugte Nachricht validiert gegen die JSON-Schemas in `external/Thesis-Datenspec/schemas/`, verschärft um `additionalProperties: false` (ein Tippfehler im Schlüssel fällt auf). Die Topics werden mit `datenspec.topics` verglichen, sobald `datenspec` installiert ist (sonst übersprungen).
- Invarianten: `seq` lückenlos je Typ und Scope; `n_data` = Anzahl `data`; Start und Ende im selben Boot, `up`/`seq` des Endes ≥ bzw. > Start; `ntp.last_up ≤ up`; `buf.fill ≤ cap`; `sd.free ≤ sd.total`; `peak_nm = null` für `vis` (Konsistenzregeln aus `spec-aenderungen.md` #4).
- Determinismus: zwei Läufe mit gleichem Seed sind byte-gleich.
- Befehlsautomat: Tabelle aus 3.3 als parametrisierter Test.

### 8.2 Fixtures für die Pipeline (`tests/fixtures/`)

Für den MQTT-Weg schreibt `picosim run <szenario> --offline --dump datei.jsonl` alle Nachrichten mit Topic und Simulationszeit; daraus lassen sich `raw_messages`-Zeilen für Unit-Tests von `processor` bauen. **(angepasst durch ADR 0012)** `picosim run <szenario> --offline --sd-dir <ordner>` schreibt die SD-Dateien samt Manifest; die Tests erzeugen sie in `tmp_path` statt aus eingecheckten Golden Files.

Später: `picosim sd <szenario> --out tests/fixtures/sd/` erzeugt kleine Golden Files (wenige hundert Zeilen) samt Manifest. Sie werden eingecheckt und nur per Skript neu erzeugt; ein Test prüft, dass das Skript dieselben Bytes erzeugt. Damit kann der SD-Importer ohne Simulator-Lauf getestet werden.

### 8.3 Unit-Tests der Pipeline (`tests/unit/`)

`MemorySink`-Ausgaben werden zu `raw_messages`-Zeilen und gehen direkt in die reine Verarbeitungsfunktion von `processor`. Jede Zeile aus der Tabelle in Abschnitt 6 wird ein Testfall mit erwartetem `result`.

### 8.4 Integrationstests (`tests/integration/`, Marker `integration`)

Vorhanden: `simulator/tests/test_sim_mqtt.py` mit der Fixture `mqtt_broker` (Mosquitto per testcontainers mit `infra/mosquitto/mosquitto.conf`, oder ein laufender Broker über `PICOSIM_TEST_MQTT=host:port`). Die Fixtures für DB und Pipeline-Dienste folgen mit Ingestor und `processor`.

pytest-Fixtures mit testcontainers:

| Fixture | Inhalt |
|---|---|
| `broker` | Mosquitto mit `infra/mosquitto/mosquitto.conf` |
| `raw_db` | TimescaleDB, `pipeline.migrate raw` ausgeführt |
| `pipeline` | `ingestor`, `sd-importer`, `processor` als Subprozesse (oder In-Process), Session-Scope |
| `simulate(szenario, speed=…)` | führt ein Szenario aus, wartet bis `processing_backlog` leer ist, gibt das Manifest zurück |

Ein Test besteht dann im Kern aus `manifest = simulate("mqtt_outage")` und `assert_db_matches_manifest(raw_db, manifest)`.

### 8.5 Szenario-Katalog (erste Auswahl)

| Szenario | Prüft | Stand |
|---|---|---|
| `happy_path` | 1 Pico, Start per Befehl, Ende nach Dauer | ✅ |
| `session_three_picos` | Session, `thesis/all/cmd`, 3 Acks, 3 Messreihen, Tags, Annotation | ✅ |
| `manual_stop` | Standarddauer bei `dur = null`, `reason = manual` mit `cmd_id` | ✅ |
| `gain_regulation` | Profil `agc_dark`: `gain_control.mode = dark`, Gain je Aufnahme aus `stages`, `runs.gain_*` (Spec 0.5.0) | ✅ |
| `gated_capture` | Profil `afterglow`: `dark`, `blue`, gated `blue` und gated `vis` mit eigenem Timing je Schritt, `run_captures`, `tcs_captures.gated` (Spec 0.6.0) | ✅ |
| `scatter_split` | Profil `scatter_split`: zwei `dark` je Zyklus, eins vor `nir`, eins vor `blue`/`vis` (Spec 1.0.0) | ✅ |
| `command_rejections` | Start während laufender Messreihe und Stopp mit falscher `run`: `ack rejected` | ✅ |
| `reboot_mid_run` | kein Ende-Datensatz (`aborted` per Beleg), Boot-Wechsel, `info` neu, Last Will | ✅ |
| `unsynced_start` | `ts = null` bis zur ersten Synchronisation | ✅ |
| `device_start` | Start und Stopp am Gerät, `cmd_id = null`, unbegrenzt | ✅ |
| `alerts_and_errors` | `alert` raised/cleared mit `ref_seq`, Alarm außerhalb einer Messreihe (`run`, `ref_seq` `null`, Spec 0.5.0), `err`, Sensor `null`, 85,0 °C | ✅ |
| `soak_1h` (`instant`) | 3 Picos × 10 Hz × 1 h = 105.000 `data`; ~20 s offline | ✅ |
| `mqtt_outage` | Puffer, Nachsenden in Reihenfolge und rückwärts (Ende vor Start), Last Will beim Abbruch, Verluste einzeln/Bereich/Rate, verlorener Start und verlorenes Ende | ✅ |
| `duplicates_and_conflicts`, `garbage` | `duplicate`, `conflict`, `json`, `schema`, `mapping`, `ignored` | ✅ |
| `mapping_rules` | Fälle aus dem `processor`-Plan: Start mit unbekannter Session, falsche ROM, Alarm auf fremdem Sub-Topic, Ende mit kleinerem `up`, zweites Ack, zweite `info`, `run` aus dem alten Boot, Notiz zu unbekanntem Pico (falscher `status` steht in `garbage`) | ✅ |
| `lost_end_then_sd`, `sd_power_loss` | SD-Import: verlorener Start und verlorenes Ende nur auf der Karte; abgeschnittene Zeile, NUL-Block, kaputte Zeile, frühere Kopie, `incomplete` | ✅ 2026-10-22 (geratenes Format) |

## 9. Entscheidungen

| # | Frage | Entscheidung (2026-10-02) |
|---|---|---|
| 1 | SD-Dateiformat | **zurückgestellt**: SD wird erst simuliert, wenn die Firmware fertig ist. **(angepasst durch ADR 0012, F)** Seit 2026-10-22 mit geratenem Format simuliert; nach der Firmware abgleichen |
| 2 | Ablage | eigenes Paket `picosim` als uv-Workspace-Mitglied in `simulator/` |
| 3 | JSON-Schema-Prüfung | ja, `jsonschema` in der Gruppe `dev` |
| 4 | Szenario-Format | Python |
| 5 | Ausführung | nur auf dem Host; jeder Pico als eigener MQTT-Client |

**Aufgefallen beim Bau** (für Firmware und Architektur zu klären):

- **Persistente Session und Befehle:** `architecture.md` §4.3 sendet Befehle bewusst nicht retained, damit ein alter Stopp nicht nach einem Reconnect wirkt. Mit persistenter Session (§4.1) hält der Broker aber QoS-1-Befehle für einen ausgeschalteten Pico auf und stellt sie beim nächsten Verbinden zu, also mit demselben Effekt. Der Simulator bildet das ab (`--clean-session` schaltet es ab). Möglicher Ausweg in der Firmware: Befehle verwerfen, deren `ts` vor dem Boot liegt.
- **Korrektur der ersten Synchronisation:** Der Simulator meldet als erstes `last_corr` den Sprung vom RTC-Startwert des RP2 (2021-01-01) auf die echte Zeit, also rund 1,8·10⁸ s. Ob die Firmware das so meldet oder 0, sollte die Spec festlegen; das Zeitsync-Dashboard muss den Wert sonst ausblenden.

## 10. Umsetzung in Schritten

| Schritt | Inhalt | Stand |
|---|---|---|
| 0 | Workspace, Paketgerüst, CLI | ✅ |
| 1 | Uhr, Flash, Sensoren, Datensätze, Bus im Prozess, Tests aus 8.1 | ✅ |
| 2 | MQTT mit eigenem Client pro Pico und Laptop, Last Will, Befehle (3.3), `laptop.py`, `picosim run` und `picosim listen` | ✅ |
| 3 | `faults.py` für den MQTT-Weg (Umfang in §6), Szenarien `mqtt_outage`, `duplicates_and_conflicts`, `garbage`, `mapping_rules`; Manifest mit erwarteten Ergebnissen; Voraussetzung für `plan-processor.md` | ✅ 2026-10-06 |
| 4 | pytest-Fixtures für DB und Pipeline-Dienste, `assert_db_matches_manifest` | ✅ 2026-10-11 (`tests/integration/manifest_check.py`, `services.py`, `test_processing_e2e.py`) |
| 5 | `SdSink`, SD-Störungen, Manifest mit `sd_files`, `assert_sd_matches_manifest` (ADR 0012, F) | ✅ 2026-10-22 (`sd.py`, `simulator/tests/test_sim_sd.py`, `tests/integration/test_sd_e2e.py`) |
| 5 | SD-Ausgabe, Golden Files, SD-Szenarien | nach der Firmware |

## 11. Bedienung

```bash
uv lock                       # einmalig nach dem Hinzufügen des Workspace-Mitglieds
uv sync

uv run picosim list
uv run picosim run happy_path                         # Echtzeit gegen localhost:1883
uv run picosim run session_three_picos --pace fast --speed 20
uv run picosim run soak_1h --pace instant --manifest soak.json
uv run picosim run alerts_and_errors --offline --dump msgs.jsonl   # ohne Broker
uv run picosim listen --devices 3 --sample-ms 500     # wartet auf Befehle der Laptop-CLI

uv run pytest simulator/tests -m "not integration"    # ohne Docker
uv run pytest simulator/tests                         # mit Mosquitto im Container
PICOSIM_TEST_MQTT=localhost:1883 uv run pytest simulator/tests   # gegen laufenden Broker
```

`--state-dir` (Standard `.picosim/`, nicht im Git) hält die Zähler `boot` und `run`; ohne ihn würde ein zweiter Lauf gegen dieselbe Datenbank dieselben Schlüssel erzeugen. `--seed` wählt andere Geräte-IDs.
