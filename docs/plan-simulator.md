# Plan: Pico-Simulator für Tests der Pipeline

Stand: 2026-10-02
Status: Entwurf, offene Entscheidungen siehe [Abschnitt 9](#9-offene-entscheidungen)
Basis: `datenspec` v0.3.0, JSON-Kopie in [`schemas/v3/`](../schemas/v3/) (Nachrichten tragen `v` = 2), Ingest nach [ADR 0003](adr/0003-ingest-elt.md)

## 1. Ziel

Der Simulator ersetzt beliebig viele Raspberry Pi Picos, damit sich MQTT-Ingestor, SD-Importer, `processor` und Auswertung ohne Hardware entwickeln und automatisch testen lassen.

| Anforderung | Begründung |
|---|---|
| **Spec-treu**: jede Nachricht wird aus den `datenspec`-Modellen erzeugt | Der Simulator testet die Pipeline, nicht seine eigene Lesart des Schemas |
| **Beide Wege**: MQTT live und SD-Karte als JSONL | Abgleich MQTT ↔ SD ist Kern der Auswertung |
| **Deterministisch**: gleicher Seed → byte-gleiche Ausgabe | reproduzierbare Tests, Golden Files |
| **Bekannte Wahrheit**: der Simulator protokolliert, was er erzeugt und welche Fehler er eingebaut hat (Manifest) | Orakel für Integrationstests; wahre Uhr-Offsets erlauben, die Zeitkorrektur der Auswertung zu bewerten |
| **Gezielte Fehler**: Verluste, Duplikate, Konflikte, Neustarts, kaputte Zeilen … | jeder `result`/`error_stage` aus ADR 0003 C1/C2 muss erzeugbar sein |
| **Mehrere Picos gleichzeitig**, auch gemeinsam per Session gestartet | Randbedingung aus `architecture.md` §1 |
| **Reagiert auf Befehle** (`cmd` → `ack`, `run`) | Steuerung vom Laptop (§4.3) testbar, auch manuell mit der echten CLI |

Nicht-Ziel: MicroPython-Firmware emulieren. Der Simulator ist normales CPython und modelliert nur das von außen sichtbare Verhalten.

## 2. Ablage im Repo

| Variante | Tradeoff |
|---|---|
| **uv-Workspace-Mitglied `simulator/` (Paket `picosim`)** ✅ (Vorschlag) | Passt zur vorgesehenen Repo-Struktur (`architecture.md` §9); nur in der Dev-Gruppe, landet also nicht im Docker-Image (`--no-default-groups`); eigener Namensraum, keine Abhängigkeit von `pipeline`. Kostet einen Eintrag `[tool.uv.workspace]` und eine zweite `pyproject.toml`. |
| `src/pipeline/simulator/` | Kein Workspace nötig. Testcode im Produktiv-Image; Versuchung, Code der Pipeline (Parser, Mapping) mitzubenutzen, wodurch der Simulator Fehler der Pipeline nicht mehr findet. |
| lose Skripte unter `simulator/` | Am wenigsten Aufwand. Nicht importierbar aus `tests/`, kein CLI, kein Typcheck. |

**Regel:** `picosim` importiert nie aus `pipeline`. Gemeinsam ist nur `datenspec`.

```
simulator/
├── pyproject.toml                 Paket picosim, Abhängigkeiten: datenspec, paho-mqtt, typer, numpy
└── src/picosim/
    ├── __main__.py                CLI (typer)
    ├── clock.py                   Simulationszeit, Pico-Uhr (up, RTC, Drift, NTP)
    ├── device.py                  SimPico: Zustandsautomat, Zähler, Befehle
    ├── flash.py                   persistente Zähler (boot, run) als JSON-Datei
    ├── sensors.py                 DHT22, DS18B20, TCS3448 als Signalmodelle
    ├── records.py                 Aufbau der datenspec-Modelle (Header, alle k)
    ├── sinks/                     memory.py, mqtt.py, sd.py
    ├── laptop.py                  cmd, session, annotation, tag
    ├── faults.py                  Fehlerinjektion
    ├── manifest.py                Wahrheit: was erzeugt, was gestört, was erwartet
    ├── scheduler.py               Ereignisschleife über alle Picos
    └── scenarios/                 benannte, geseedete Szenarien
```

In der Haupt-`pyproject.toml`: `picosim = { workspace = true }` unter `[tool.uv.sources]`, `picosim` in der Gruppe `dev`.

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
- `boot`, `run`: in `flash.py` persistent (JSON-Datei pro Pico), damit ein simulierter Neustart oder ein zweiter Lauf weiterzählt.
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
- **TCS3448**: eine Messung pro Eintrag in `info.capture.sequence` (`dark`, `nir`, `blue`, `vis`), `dt` aus `settle_ms`/`on_ms`, Gain 0…12, `atime`/`astep`, Rohcounts ≤ min(65535, (atime+1)·(astep+1)), `sat` bei Vollausschlag, LED-Duty passend zur Beleuchtung.
- **Ausfall**: Sensor als Ganzes `null` (DHT22, DS18B20, TCS3448 einzeln), auch passend zu `info.sensors`.

**Alarme**: Schwellwerte mit Hysterese auf DHT22-Temperatur und -Feuchte erzeugen `alert` (`raised`/`cleared`, `ref_seq` = auslösender `data`-Datensatz) auf `thesis/<dev>/alert/<id>`, retained.

### 3.5 Telemetrie

`tele` mit plausiblen, konsistenten Werten: `mem_free`, `cpu_temp`, `wlan` (RSSI, `null` bei getrenntem WLAN), `mqtt` (Zähler `pub_ok`/`pub_fail`/`reconnects` passen zu den Fehlern des Szenarios), `sd`, `buf` (`fill ≤ cap`, steigt während eines MQTT-Ausfalls), `ntp` (`null` bis zum ersten Sync).

## 4. Ausgänge (Sinks)

Jeder Datensatz entsteht einmal als `datenspec`-Modell und wird an alle aktiven Sinks gegeben. Fehlerinjektion sitzt **zwischen** Modell und Sink, damit ein Fehler gezielt nur einen Weg trifft (z. B. Verlust nur bei MQTT).

| Sink | Verhalten |
|---|---|
| `MemorySink` | sammelt `(topic, payload_bytes, source, t_sim)`; für Unit-Tests ohne Broker und DB, z. B. als Eingabe für `processor` als reine Funktion über `raw_messages` (ADR 0003 A) |
| `MqttSink` | paho-mqtt v2, eine Client-ID pro Pico, QoS 1, persistente Session, Last Will `status: offline` (retained), Topics aus `datenspec.topics.TOPICS`; puffert während eines Ausfalls und sendet danach nach (wie die Firmware: `buf`) |
| `SdSink` | JSONL, eine Zeile pro Datensatz, `\n`-getrennt, UTF-8; schreibt in ein Verzeichnis (z. B. `data/sd_inbox/`) erst nach Abschluss der Datei per atomarem Umbenennen, damit der Importer keine halbe Datei sieht |

Welche Typen auf die SD-Karte gehören und wie Dateien aufgeteilt und benannt sind, legt die Spec nicht fest. Der Simulator macht das per Strategie umschaltbar (siehe [9](#9-offene-entscheidungen), Punkt 1).

## 5. Laptop-Seite

`laptop.py` erzeugt `cmd`, `session` (mit `variety`), `annotation` und `tag` aus den `datenspec`-Modellen und sendet sie auf die Laptop-Topics. Damit sind Szenarien wie „Session mit drei Picos starten, Tag setzen, einen Pico manuell stoppen“ vollständig simulierbar, bevor die Laptop-CLI (`src/pipeline/control/`) existiert. Sobald es sie gibt, laufen Integrationstests zusätzlich mit der echten CLI gegen simulierte Picos (`picosim listen`).

## 6. Fehlerinjektion

Deklarativ pro Szenario, jede Störung landet mit dem erwarteten Ergebnis im Manifest.

| Störung | Weg | Erwartung in der Pipeline |
|---|---|---|
| Nachricht verloren (Einzelne, Bereich, Rate) | MQTT | Lücke in `measurements.seq` (MQTT), SD vollständig |
| QoS-1-Wiederholung (gleiche Bytes, `dup`-Flag) | MQTT | `duplicate` |
| Retained-Neuzustellung (`info`, `alert`, `status`) beim Reconnect des Ingestors | MQTT | `duplicate` |
| Broker-Ausfall mit Pufferung, Nachsenden in Reihenfolge oder vertauscht | MQTT | alle `ok`, `buf.fill` steigt, `mqtt.reconnects` zählt |
| Verbindungsabbruch ohne Disconnect | MQTT | Last Will → `device_status = offline` |
| gleicher Schlüssel, anderer Inhalt (doppelt vergebenes `seq`) | beide | `conflict` |
| zweite, längere SD-Kopie derselben Messreihe | SD | überlappende Zeilen `duplicate`, Rest `ok` |
| abgeschnittene letzte Zeile (Stromausfall) | SD | `error`/`json`, Import `incomplete` |
| Nullbytes / ungültiges UTF-8 am Dateiende | SD | `decode_note` gesetzt |
| kaputtes JSON mitten in der Datei | beide | `error`/`json` |
| gültiges JSON, Schema verletzt (z. B. `rh` = 55 statt 0,55) | beide | `error`/`schema` |
| `dev` im Topic ≠ `dev` im Payload | MQTT | `error`/`mapping` |
| unbekanntes Topic unter `thesis/` | MQTT | `ignored` |
| Neustart während einer Messreihe | beide | kein Ende, `runs_current.effective_state = aborted` |
| Ende geht per MQTT verloren, liegt auf SD | MQTT | erst `overdue`/`aborted`, nach SD-Import `finished` |
| Start geht verloren | MQTT | Platzhalter-Messreihe, SD-Import ergänzt |
| `data` mit unbekannter `session` | beide | Platzhalter in `sessions` |
| Start ohne NTP-Sync, später Sync mit Sprung | beide | `ts_quality = estimated`, dann `synced` |
| Sensor-Ausfall, DS18B20 85,0 °C, Sättigung TCS3448 | beide | `ok`, Werte `null` bzw. markiert |

Ungültige Nachrichten lassen sich aus den Modellen nicht bauen. `faults.py` verändert deshalb das serialisierte `dict` bzw. die Bytes **nach** der Modell-Erzeugung.

## 7. Manifest (Testorakel)

Nach jedem Lauf schreibt der Simulator ein Manifest (JSON, zusätzlich als Python-Objekt für pytest):

- Picos mit `dev`, Boots, Messreihen (`run`, `dur`, `session`, `cmd_id`, `n_data`, `end_reason` oder „kein Ende“)
- pro Weg die gesendeten Schlüssel je Typ (`(dev, run, seq)` bzw. `(dev, boot, k, seq)`), getrennt nach MQTT und SD
- jede Störung mit betroffenen Schlüsseln und erwartetem `result`/`error_stage`
- erwarteter `effective_state` und Import-Status pro SD-Datei
- wahre Uhrparameter pro Pico und Sync-Abschnitt (`C`, Drift)

Ein Hilfsmodul unter `tests/` (`assert_db_matches_manifest`) vergleicht Manifest und Rohdaten-DB (`raw_processing`, `measurements`, `runs_current`, `imports_summary` …). Es gehört zu den Tests, nicht zu `picosim`, weil es das DB-Schema kennt.

## 8. Tests

### 8.1 Tests des Simulators selbst (`simulator/tests/`)

- Jede erzeugte Nachricht validiert gegen die `datenspec`-Modelle und gegen die JSON-Schemas in `schemas/v3/` (fängt Abweichungen zwischen Paket und JSON-Kopie).
- Invarianten: `seq` lückenlos je Typ und Scope; `n_data` = Anzahl `data`; Start und Ende im selben Boot, `up`/`seq` des Endes ≥ bzw. > Start; `ntp.last_up ≤ up`; `buf.fill ≤ cap`; `sd.free ≤ sd.total`; `peak_nm = null` für `vis` (Konsistenzregeln aus `spec-aenderungen.md` #4).
- Determinismus: zwei Läufe mit gleichem Seed sind byte-gleich.
- Befehlsautomat: Tabelle aus 3.3 als parametrisierter Test.

### 8.2 Fixtures für die Pipeline (`tests/fixtures/`)

`picosim sd <szenario> --out tests/fixtures/sd/` erzeugt kleine Golden Files (wenige hundert Zeilen) samt Manifest. Sie werden eingecheckt und nur per Skript neu erzeugt; ein Test prüft, dass das Skript dieselben Bytes erzeugt. Damit kann der SD-Importer ohne Simulator-Lauf getestet werden.

### 8.3 Unit-Tests der Pipeline (`tests/unit/`)

`MemorySink`-Ausgaben werden zu `raw_messages`-Zeilen und gehen direkt in die reine Verarbeitungsfunktion von `processor`. Jede Zeile aus der Tabelle in Abschnitt 6 wird ein Testfall mit erwartetem `result`.

### 8.4 Integrationstests (`tests/integration/`, Marker `integration`)

pytest-Fixtures mit testcontainers:

| Fixture | Inhalt |
|---|---|
| `broker` | Mosquitto mit `infra/mosquitto/mosquitto.conf` |
| `raw_db` | TimescaleDB, `pipeline.migrate raw` ausgeführt |
| `pipeline` | `ingestor`, `sd-importer`, `processor` als Subprozesse (oder In-Process), Session-Scope |
| `simulate(szenario, speed=…)` | führt ein Szenario aus, wartet bis `processing_backlog` leer ist, gibt das Manifest zurück |

Ein Test besteht dann im Kern aus `manifest = simulate("mqtt_outage")` und `assert_db_matches_manifest(raw_db, manifest)`.

### 8.5 Szenario-Katalog (erste Auswahl)

| Szenario | Prüft |
|---|---|
| `happy_path` | 1 Pico, Start per Befehl, Ende nach Dauer, MQTT und SD identisch |
| `session_three_picos` | Session, `thesis/all/cmd`, 3 Acks, 3 Messreihen |
| `manual_stop` / `stop_rejected` | `reason = manual`, `ack rejected` |
| `reboot_mid_run` | `aborted` per Beleg, Boot-Wechsel, `info` neu |
| `mqtt_outage` | Puffer, Nachsenden, Last Will, Lücken nur bei MQTT |
| `lost_end_then_sd` | `overdue`/`aborted` → `finished` nach SD-Import |
| `unsynced_start` | geschätzte Zeit, späterer Sync, Zeitkorrektur gegen Manifest |
| `sd_power_loss` | abgeschnittene Zeile, Nullbytes, `incomplete` |
| `duplicates_and_conflicts` | `duplicate`, `conflict`, zweite SD-Kopie |
| `garbage` | `json`, `schema`, `mapping`, `ignored` |
| `soak_24h` (`instant`, nur manuell) | ~864.000 `data` bei 10 Hz; Laufzeit von `processor`, Speicher der Auswertung |

## 9. Offene Entscheidungen

1. **SD-Dateiformat** (mit der Firmware abzustimmen): eine Datei pro Messreihe oder pro Boot? Welche Typen stehen auf der Karte (`data` und `run` sicher; `tele`, `log`, `err`, `alert`, `ack`, `info`?), Dateiname (z. B. `<dev>_b<boot>_r<run>.jsonl`)? `imports.status = complete` setzt den Ende-Datensatz der Messreihe voraus, das spricht für eine Datei pro Messreihe. Bis zur Entscheidung: Strategie `per_run` als Standard, `per_boot` umschaltbar.
2. **Ablage**: Workspace-Mitglied `simulator/` (Vorschlag) oder `src/pipeline/simulator/`.
3. **JSON-Schema-Prüfung** in den Simulator-Tests: braucht `jsonschema` als zusätzliche Dev-Abhängigkeit.
4. **Szenario-Format**: Python (typisiert, von `ty` geprüft, Vorschlag) oder TOML/YAML (ohne Code änderbar).
5. **Docker**: Simulator nur auf dem Host gegen den freigegebenen Port 1883 (Vorschlag) oder zusätzlich als Compose-Dienst im Profil `sim`.

## 10. Umsetzung in Schritten

| Schritt | Inhalt | Ergebnis |
|---|---|---|
| 0 | Entscheidungen aus 9, Workspace und Paketgerüst, CLI-Stub | `uv run picosim --help` |
| 1 | `clock`, `flash`, `sensors`, `records`, `device` ohne Befehle, `MemorySink`, `SdSink`, Tests aus 8.1 | `picosim sd happy_path` erzeugt gültige SD-Dateien → SD-Importer kann starten |
| 2 | `MqttSink`, Last Will, Befehle (3.3), `laptop.py`, `picosim run` und `picosim listen` | Live-Picos für Ingestor und Grafana |
| 3 | `faults.py`, `manifest.py`, Szenarien aus 8.5 | jedes `result` aus ADR 0003 erzeugbar |
| 4 | Golden Files (8.2), pytest-Fixtures und `assert_db_matches_manifest` (8.4) | Integrationstests, sobald Ingestor und `processor` stehen |
| 5 | optional: Compose-Profil `sim`, `soak_24h`, Demo-Dashboard | Last- und Langzeittests |

Schritte 1 und 2 sind unabhängig von der Pipeline und können sofort beginnen; Schritt 4 wächst mit Ingestor, SD-Importer und `processor` mit.
