# Architektur der Datenpipeline

Stand: 2026-09-29

## 1. Ziel und Umfang

Mehrere Raspberry Pi Picos erfassen Messdaten, Logs und Telemetrie. Jeder Pico liefert seine Daten auf zwei Wegen:

- **live per MQTT** über das Netzwerk
- **nachträglich per SD-Karte** als JSONL-Datei

Die Pipeline nimmt beide Wege an, speichert die Rohdaten unverändert und getrennt nach Quelle, wertet abgeschlossene Messreihen aus und legt die Ergebnisse in einer eigenen Datenbank ab. Grafana zeigt die Telemetrie der Picos und der Pipeline sowie erste Auswertungen.

Die Pico-Firmware ist nicht Teil dieses Repos. Die Schnittstelle zur Firmware ist das Nachrichtenschema in [`schemas/`](../schemas/).

### Randbedingungen

| Punkt | Festlegung |
|---|---|
| Anzahl Picos | mehrere gleichzeitig |
| Datenrate | ≤ 10 Messwerte pro Sekunde und Pico |
| Format SD-Karte | JSONL, gleiches Schema wie die MQTT-Payload |
| Auswertung | nach Abschluss einer Messreihe, nicht in Echtzeit |
| Ende einer Messreihe | nach fester Dauer, optional manueller Stopp vom Laptop |

## 2. Überblick

```mermaid
flowchart LR
    NTP[NTP-Server<br/>chrony] -. Zeit .-> P[Picos 1..n]
    LT[Laptop-CLI] -- start/stop --> B
    P -- MQTT JSON --> B[Mosquitto]
    P -. JSONL .-> SD[(SD-Karte)]

    B --> MI[MQTT-Ingestor]
    SD --> SI[SD-Importer]
    SI --> ARCH[(Datei-Archiv)]

    MI & SI --> RAW[(Rohdaten-DB<br/>PostgreSQL + TimescaleDB)]
    RAW -- Messreihe beendet / SD importiert --> EV[Auswertung]
    EV --> RES[(Ergebnis-DB<br/>PostgreSQL)]
    EV -. Zeitkorrektur-Kopie .-> RAW
    EV --> PQ[(Parquet-Archiv)]

    RAW & RES --> G[Grafana]
    MI & SI & EV -- Metriken --> PR[Prometheus] --> G
```

### Grundprinzipien

1. **Ein Datenformat** für MQTT und SD. Dadurch gibt es nur einen Parser.
2. **Jeder Datensatz ist eindeutig identifizierbar** über `device_id` + `seq` im jeweiligen Scope (Messreihe oder Boot, siehe §3). Darauf beruhen der Betrieb mehrerer Picos, die Deduplizierung und der Abgleich MQTT ↔ SD.
3. **Rohdaten sind unveränderlich.** MQTT- und SD-Daten werden nebeneinander gespeichert, nicht zusammengeführt. Die Quelle wird mitgespeichert. Die Datenbank erzwingt das über Rollenrechte.
4. **Die Auswertung ist eine Einbahnstraße.** Sie liest nur Rohdaten, schreibt nur Ergebnisse und ist versioniert. Einzige Ausnahme: eine Kopie der Zeitkorrektur-Parameter in `clock_corrections` (§4.2).
5. **Der Pico entscheidet selbst.** Die Dauer einer Messreihe überwacht er lokal. Netzwerk und Laptop sind für den Ablauf nicht notwendig.

## 3. Datenmodell der Nachrichten

Die verbindliche Definition steht in [`schemas/v1/`](../schemas/v1/). Hier nur der Aufbau.

### Pflichtfelder der Pico-Datensätze

| Feld | Bedeutung |
|---|---|
| `v` | Schema-Version |
| `type` | Art des Datensatzes, siehe unten |
| `device_id` | eindeutige Pico-ID, z. B. aus der Flash-Unique-ID |
| `run_id` | ID der Messreihe, vom Pico vergeben (aus `boot_id` und Zähler). Fehlt außerhalb von Messreihen. |
| `seq` | fortlaufende Nummer pro Typ, Scope siehe unten |
| `ts_device` | Zeitstempel des Picos in UTC (Wall-Clock), in ms-Auflösung |
| `uptime_ms` | monotone Zeit seit Boot, springt nie und läuft nicht über |
| `boot_id` | Zähler der Neustarts |

Eingesetzt wird der Raspberry Pi Pico 2, der Zeitstempel in ms-Auflösung liefert. `uptime_ms` darf nicht überlaufen; falls die verwendete Zeitquelle (z. B. `time.ticks_ms()` in MicroPython) periodisch umbricht, führt die Firmware einen eigenen, fortlaufenden Zähler.

### Datentypen

| `type` | Inhalt | `seq`-Scope |
|---|---|---|
| `measurement` | Messwerte | pro Messreihe |
| `log` | Log-Level und Nachricht | pro Boot |
| `telemetry` | RSSI, Akku, freier RAM, Uptime, Fehlerzähler | pro Boot |
| `sync` | Ergebnis einer Zeitsynchronisation: Offset, Round-Trip-Time | pro Boot |
| `run_start` | Beginn einer Messreihe: Firmware-Version, Sensor-Konfiguration, Sync-Status, geplante Dauer, ggf. `session_id` | – (Schlüssel `run_id`) |
| `run_end` | Ende einer Messreihe: `end_reason`, Anzahl Messwerte | – (Schlüssel `run_id`) |
| `cmd` / `ack` | Steuerbefehle vom Laptop und deren Bestätigung (nur MQTT) | – (Schlüssel `cmd_id`) |
| `session` | Anlegen einer Session mit Beschreibung (vom Laptop, nur MQTT) | – (Schlüssel `session_id`) |
| `annotation` | zeitgestempelte Notiz zu Pico, Messreihe oder Session (vom Laptop, nur MQTT) | – |

`seq` zählt **pro Typ**, damit sich Verluste je Typ direkt erkennen lassen und Typen mit nur einem Übertragungsweg keine Scheinlücken erzeugen. Messwerte gibt es nur in Messreihen und zählen daher pro Messreihe, alle anderen gezählten Typen pro Boot. Ein Neustart beendet eine laufende Messreihe.

Ändert sich das Format, entsteht eine neue Schema-Version (`v2/`). Der Parser muss alle Versionen lesen können, damit ältere SD-Karten importierbar bleiben.

## 4. Komponenten

### 4.1 MQTT-Broker (Mosquitto)

Topic-Struktur:

```
thesis/<device_id>/measurement
thesis/<device_id>/log
thesis/<device_id>/telemetry
thesis/<device_id>/run            Start/Ende einer Messreihe
thesis/<device_id>/status         online/offline per Last Will, retained
thesis/<device_id>/cmd            Befehl an einen Pico
thesis/<device_id>/cmd/ack        Bestätigung vom Pico
thesis/all/cmd                    Befehl an alle Picos
```

- QoS 1 mit persistenter Session. Duplikate sind unkritisch, weil `seq` sie erkennbar macht. In `raw_messages` bleiben sie erhalten, damit sich die Duplikatrate messen lässt.
- Jeder Pico hat eine eigene Client-ID.
- Last Will & Testament meldet, wenn ein Pico offline geht.
- **ACLs:** Ein Pico darf nur unter seiner eigenen `device_id` publizieren und nur seine eigenen `cmd`-Topics sowie `thesis/all/cmd` abonnieren. Auf `cmd`-Topics publiziert nur der Laptop bzw. ein späterer Control-Service.

### 4.2 Zeitsynchronisation

Die interne RTC des Picos verliert beim Stromausfall die Zeit, und der Quarz driftet. Deshalb:

- **Lokaler NTP-Server** (chrony) direkt auf dem Pipeline-Host, nicht im Container. Die Picos brauchen kein Internet.
- Der Pico synchronisiert beim Boot und danach periodisch, etwa alle 10–30 Minuten.
- Jede Synchronisation erzeugt einen `sync`-Datensatz, per MQTT und auf der SD-Karte.
- Eine Messreihe startet möglichst nach erfolgreicher Synchronisation, ist aber auch ohne erlaubt.

**Unsynchronisierte Zeitstempel.** Ohne Synchronisation meldet ein Pico unplausible Zeiten (z. B. 2021-01-01). Weil `ts_device` die Zeitspalte der Hypertables ist, würden solche Zeilen in alten Chunks landen. Der Ingest speichert deshalb drei Spalten:

| Spalte | Bedeutung |
|---|---|
| `ts_device` | beste bekannte Zeit, Zeitspalte der Hypertable |
| `ts_device_reported` | vom Pico gemeldeter Originalwert |
| `ts_quality` | `synced` oder `estimated` |

Die Schätzung beim Ingest ist bewusst einfach: `ts_received` (MQTT) bzw. Import-Zeitpunkt (SD), zurückgerechnet über `uptime_ms`. Für reine SD-Messreihen ist sie grob, bis das Korrekturmodell greift.

**Zeitkorrektur.** Mit `uptime_ms` und den Sync-Events lassen sich Zeitstempel nachträglich korrigieren, auch für Daten, die nur auf der SD-Karte liegen. Die Korrektur ist eine Auswertung:

- Die Auswertung berechnet pro Boot bzw. Messreihe Offset und Drift und speichert sie versioniert in der Ergebnis-DB. Verschiedene Korrekturmethoden lassen sich so vergleichen.
- Sie kopiert die Parameter zusätzlich in die Tabelle `clock_corrections` der Rohdaten-DB. Das ist die einzige Stelle, an der die Auswertung in die Rohdaten-DB schreibt.
- Eine View in der Rohdaten-DB wendet die neueste Korrektur an (`ts_device + offset + drift · Δuptime`), damit Grafana korrigierte Zeit anzeigen kann.
- Die Rohdaten selbst werden nie geändert.

Für längeren Offline-Betrieb wäre ein externes RTC-Modul mit Batterie (z. B. DS3231) die robuste Ergänzung.

### 4.3 Steuerung vom Laptop

Die Laptop-CLI (`src/pipeline/control/`) sendet `start`- und `stop`-Befehle über MQTT.

- **Start:** mit `duration_s` und optional einer gemeinsamen `session_id` für mehrere Picos. Ohne Angabe gilt die Standarddauer aus der Pico-Konfiguration.
- **Stopp:** nennt die `run_id`. Passt sie nicht zur laufenden Messreihe, ignoriert der Pico den Befehl.
- Jeder Befehl trägt eine eindeutige `cmd_id`. Der Pico antwortet mit einem `ack`.
- **Befehle werden nie retained gesendet**, sonst würde ein alter Stopp nach einem Reconnect die nächste Messreihe beenden.
- Der Ingestor schreibt alle Befehle und Acks mit. So ist nachvollziehbar, wer wann gestoppt hat.
- **Sessions und Annotationen** legt die CLI ebenfalls über MQTT an (Typen `session` und `annotation`). Der Ingestor schreibt sie in die Rohdaten-DB. Die CLI braucht dadurch keinen DB-Zugang, und es bleibt bei einem Schreibweg.

Später kann ein Control-Service mit REST-API und Web-Oberfläche dazukommen. Das Befehlsformat bleibt dabei gleich.

### 4.4 Ingest

**MQTT-Ingestor** (`src/pipeline/ingest_mqtt/`)

- Abonniert `thesis/+/#`, dadurch funktionieren neue Picos ohne Konfiguration. Unbekannte Picos legt er beim ersten Kontakt in `devices` an.
- Schreibt gepuffert, etwa einmal pro Sekunde als Batch.
- Trifft eine unbekannte `run_id` ein (z. B. weil `run_start` verloren ging), legt er eine Platzhalter-Messreihe an. Ein späteres `run_start`, etwa von der SD-Karte, ergänzt sie.
- Setzt eine Messreihe auf `aborted`, wenn nach geplanter Dauer plus Kulanzzeit weder `run_end` noch neue Daten gekommen sind.

**SD-Importer** (`src/pipeline/sd_import/`)

- Aufruf per CLI oder über einen überwachten Ordner (`data/sd_inbox/`).
- Berechnet einen Hash der Datei. Dieselbe Datei wird nicht zweimal importiert. Jede Datei bekommt eine Zeile in `imports`.
- Legt die Originaldatei im Archiv ab (`data/archive/`).
- Prüft die Vollständigkeit über die `run_end`-Zeile.
- Toleriert eine abgeschnittene letzte Zeile (Stromausfall): Sie wird verworfen, protokolliert und der Import als „unvollständig“ markiert.
- Fehlerhafte Zeilen brechen den Import nicht ab. Sie stehen in `raw_messages` mit Fehlervermerk.
- Setzt nach dem Import `sd_imported_at` der Messreihe.

**Gemeinsamer Kern** (`src/pipeline/common/`)

- Ein Parser und Validator für beide Wege.
- Jede empfangene Nachricht bzw. SD-Zeile wird zuerst unverändert in `raw_messages` geschrieben, mit `source`, `ts_received`, ggf. `import_id` und ggf. `parse_error`.
- Jeder geparste Datensatz bekommt `source` (`mqtt` oder `sd`) und `ts_received`.
- Unique-Keys pro Tabelle machen jeden Import idempotent:
  - `measurements`: `(device_id, run_id, seq, source, ts_device)`
  - `telemetry`, `sync_events`, `logs`: `(device_id, boot_id, seq, source, ts_device)`
  - `commands`: `cmd_id`

### 4.5 Auswertung

Der Auswertungs-Service (`src/pipeline/evaluation/`) fragt periodisch nach Messreihen, die beendet sind, aber für ihren aktuellen Datenstand noch keine Auswertung in der Ergebnis-DB haben. Eine Message-Queue ist nicht nötig.

**Ablauf:**

1. Bei `state` = `finished` bzw. `aborted`: erste Auswertung, nur mit den MQTT-Daten. Die Ergebnisse sind sofort in Grafana sichtbar.
2. Sobald `sd_imported_at` gesetzt ist: zweite Auswertung, inklusive Abgleich MQTT ↔ SD.

**Inhalte der ersten Auswertungen:**

- Vollständigkeit: fehlende `seq`, Duplikate
- Übertragungslatenz: `ts_received − ts_device`
- Wertabweichungen zwischen MQTT und SD
- Zeitkorrektur über die Sync-Events
- Statistik und Fehlerrechnung pro Messreihe

**Prinzipien:**

- Liest nur aus der Rohdaten-DB, schreibt nur in die Ergebnis-DB. Ausnahme: die Kopie der Zeitkorrektur-Parameter in `clock_corrections` (§4.2).
- Lädt eine Messreihe gefiltert nach `device_id`, `run_id` **und** ihrem Zeitraum aus `runs`, damit TimescaleDB nur die betroffenen Chunks liest.
- Jedes Ergebnis speichert `analysis_version` (Version der Analyse + Git-Commit) und die verwendeten Parameter. Alte Messreihen lassen sich mit neuen Versionen erneut auswerten, die Ergebnisse stehen nebeneinander.
- Jede Messreihe wird mit pandas in den Arbeitsspeicher geladen. Bei ≤ 10 Hz passt selbst eine 24-Stunden-Messreihe (~864.000 Zeilen) problemlos.
- Rohdaten und Ergebnisse jeder Messreihe werden zusätzlich als Parquet exportiert (`data/exports/`).

## 5. Lebenszyklus einer Messreihe

Der Zustand einer Messreihe besteht aus zwei unabhängigen Teilen, die getrennt gespeichert werden.

**Ende der Messreihe** (`runs.state`, `runs.end_reason`):

```mermaid
stateDiagram-v2
    [*] --> running: run_start (oder Platzhalter)
    running --> finished: run_end (duration / manual / error)
    running --> aborted: Timeout ohne run_end
```

**Verarbeitungsstand:**

| Frage | Wo gespeichert |
|---|---|
| SD-Daten importiert? | `runs.sd_imported_at` in der Rohdaten-DB |
| Ausgewertet, mit welcher Version und welchem Datenstand? | nur in der Ergebnis-DB (`evaluations`) |

Jede Zustandsänderung wird mit Zeitpunkt, altem und neuem Zustand und Auslöser in `run_events` festgehalten.

| `end_reason` | Auslöser |
|---|---|
| `duration` | geplante Dauer erreicht |
| `manual` | Stopp-Befehl vom Laptop (mit `cmd_id`) |
| `error` | Fehler auf dem Pico (Sensor, SD voll, …) |
| `aborted` | von der Pipeline gesetzt, kein `run_end` empfangen |

Eine abgebrochene Messreihe wird trotzdem ausgewertet, ist aber als solche gekennzeichnet.

## 6. Datenhaltung

| | Rohdaten-DB | Ergebnis-DB | Parquet-Archiv |
|---|---|---|---|
| **Technik** | PostgreSQL + TimescaleDB | reines PostgreSQL | Parquet-Dateien |
| **Inhalt** | siehe Tabelle unten | `evaluations`, `run_results`, `source_comparison`, Zeitkorrekturmodelle | Rohdaten und Ergebnisse je Messreihe |
| **Schreiber** | MQTT-Ingestor, SD-Importer; Auswertung nur `clock_corrections` | Auswertungs-Service | Auswertungs-Service |
| **Besonderheit** | Unveränderlichkeit über Rollenrechte erzwungen, vorerst keine Kompression | Verweise nur über IDs, `JSONB` für flexible Kennwerte | fester Datenstand für Notebooks und Abgabe |

### Tabellen der Rohdaten-DB

Die Entscheidungen samt verworfener Alternativen stehen in [ADR 0001](adr/0001-rohdaten-db.md).

| Tabelle | Art | Inhalt |
|---|---|---|
| `raw_messages` | Hypertable (`ts_received`) | jede empfangene MQTT-Nachricht und SD-Zeile im Original, inkl. Duplikaten, `parse_error`, `import_id` |
| `measurements` | Hypertable (`ts_device`) | Messwerte, eine Spalte pro Messgröße |
| `telemetry` | Hypertable (`ts_device`) | RSSI, Akku, RAM, Fehlerzähler … |
| `sync_events` | normal | Zeitsynchronisationen |
| `logs` | normal | Log-Meldungen der Picos |
| `commands` | normal | Befehle und Acks |
| `devices` | normal | Picos, automatisch angelegt; `last_seen` als View |
| `runs` | normal | Messreihen: `state`, `end_reason`, `sd_imported_at`, Firmware, Sensor-Konfiguration |
| `run_events` | normal | Statushistorie der Messreihen |
| `sessions` | normal | gemeinsam gestartete Messreihen, Versuchsbeschreibung |
| `run_tags` | normal | Key/Value-Tags pro Messreihe |
| `annotations` | normal | zeitgestempelte Notizen, in Grafana als Markierungen |
| `imports` | normal | importierte SD-Dateien mit Hash, Status, Zeilenzahlen |
| `clock_corrections` | normal | Kopie der Zeitkorrektur-Parameter aus der Ergebnis-DB |

- MQTT- und SD-Daten liegen in denselben Tabellen, unterschieden durch `source`.
- Die Datentabellen verweisen per Fremdschlüssel auf `runs`. Bei `telemetry`, `sync_events` und `logs` ist `run_id` optional.
- Wertelisten (`state`, `end_reason`, `source`, `ts_quality`, Log-Level) sind `text` mit `CHECK`.
- Alle Daten werden dauerhaft aufbewahrt, auch `raw_messages`.

### Entscheidungen

- **PostgreSQL für beide Datenbanken:** eine Abfragesprache, ein Backup-Verfahren, ein Grafana-Datasource-Typ. Die Trennung von Rohdaten und Ergebnissen erfolgt über zwei getrennte Datenbanken.
- **TimescaleDB nur für die Rohdaten:** automatische Partitionierung nach Zeit, `time_bucket` für Grafana-Abfragen, bei Bedarf Kompression älterer Daten und Continuous Aggregates für lange Zeiträume. Der Aufwand beschränkt sich auf ein anderes Docker-Image und wenige Befehle beim Anlegen der Tabellen.
- **Verworfen:** InfluxDB (schwach bei Joins und Metadaten, stille Überschreibung statt Deduplizierung), SQLite und DuckDB (nur ein Schreiber), MongoDB (kein Vorteil, schwache Grafana-Anbindung), pandas als Speicher (nicht persistent, kein Mehrfachzugriff). pandas wird stattdessen in der Auswertung eingesetzt.

### Hinweise zu TimescaleDB

- Unique-Keys auf Hypertables müssen die Zeitspalte enthalten, daher `ts_device` im Deduplizierungs-Schlüssel.
- Zeitspalte für die Aufteilung ist `ts_device` als beste bekannte Gerätezeit (§4.2). `ts_received` wäre beim SD-Import der Importzeitpunkt. Nur `raw_messages` nutzt `ts_received`, weil fehlerhafte Nachrichten kein lesbares `ts_device` haben.
- Chunk-Intervall: noch offen. Bei 1–3 Picos und Messreihen von höchstens einem Tag liegt eine Messreihe bei jedem Intervall ab 1 Tag in höchstens zwei Chunks. Das Intervall richtet sich nach dem RAM des Hosts und lässt sich später ändern.
- Kompression und Continuous Aggregates sind vorerst nicht aktiviert. So treffen späte SD-Importe nie komprimierte Chunks. Bei späterer Aktivierung: `segmentby (device_id, run_id, source)` für `measurements`.
- Kompression, Continuous Aggregates und Policies stehen unter der Timescale License (Community Edition). Sie ist für den Eigenbetrieb kostenlos.

## 7. Visualisierung und Telemetrie

**Datenquellen in Grafana:** Rohdaten-DB (mit TimescaleDB-Option), Ergebnis-DB, Prometheus.

**Telemetrie gibt es in zwei Arten:**

- **Pico-Telemetrie** kommt per MQTT und liegt in der Rohdaten-DB.
- **Pipeline-Telemetrie** (Nachrichten pro Sekunde, Parse-Fehler, Import- und Auswertungsdauer) stellen die Services als Prometheus-Metriken bereit.

**Dashboards:**

1. Flottenübersicht: alle Picos, online/offline, Akku, RSSI, letzte Nachricht
2. Messreihe live, filterbar nach `device_id` und `run_id`
3. Auswertung: Ergebnisse pro Messreihe, Vergleich MQTT ↔ SD
4. Pipeline-Gesundheit: Durchsatz, Fehler, Latenzen
5. Zeitsynchronisation: Drift pro Pico aus den Sync-Offsets

**Annotationen:** Die Tabelle `annotations` wird per SQL-Abfrage als Markierung in Zeitreihen-Diagrammen angezeigt. Die korrigierte Zeit ist über die View mit `clock_corrections` abrufbar.

**Alerts:** Pico offline, Datenlücken in einer laufenden Messreihe.

## 8. Betrieb

Der gesamte Stack läuft mit Docker Compose:

| Service | Aufgabe |
|---|---|
| `mosquitto` | MQTT-Broker |
| `db-raw` | Rohdaten-DB (TimescaleDB) |
| `db-results` | Ergebnis-DB (PostgreSQL) |
| `migrate` | wendet die Migrationen an, läuft einmal vor den Pipeline-Services |
| `ingestor` | MQTT-Ingestor |
| `sd-importer` | SD-Importer |
| `evaluator` | Auswertungs-Service |
| `grafana` | Visualisierung |
| `prometheus` | Metriken der Services |

- Ingestor, Importer und Auswertung nutzen dasselbe Image mit unterschiedlichem Startbefehl.
- chrony läuft direkt auf dem Host.
- Grafana-Dashboards und Datasources werden per Provisioning aus dem Repo geladen.
- Zugangsdaten stehen in `.env` (nicht im Git), eine Vorlage in `.env.example`.

### Migrationen

Das Schema entsteht aus nummerierten SQL-Dateien in `db/raw/migrations/` und `db/results/migrations/` (`001_…sql`, …). Ein kleines Python-Skript wendet sie an und führt den Stand in der Tabelle `schema_migrations`. Die Pipeline-Services starten erst, wenn `migrate` erfolgreich durchgelaufen ist (`service_completed_successfully`). `docker-entrypoint-initdb.d` ist dafür ungeeignet, weil es nur auf ein leeres Volume läuft.

### Rollen der Rohdaten-DB

Jeder Dienst hat eine eigene Rolle mit eigenen Zugangsdaten. Die Unveränderlichkeit der Rohdaten wird über Rechte erzwungen.

| Rolle | Rechte |
|---|---|
| `migrator` | Owner aller Objekte, DDL, manuelle Korrekturen |
| `ingestor` | `INSERT` + `SELECT` auf `raw_messages` und den Datentabellen; `INSERT`/`UPDATE` auf den Metadaten-Tabellen |
| `evaluator` | `SELECT` überall, Schreibrecht nur auf `clock_corrections` |
| `grafana_ro` | nur `SELECT` |

## 9. Repo-Struktur

```
├── docs/                    Architektur, ADRs, Diagramme
├── schemas/v1/              Nachrichtenschema (Vertrag Pico ↔ Pipeline)
├── src/pipeline/
│   ├── common/              Modelle, Parser/Validator, DB-Zugriff, Konfiguration, Metriken
│   ├── ingest_mqtt/         MQTT-Ingestor
│   ├── sd_import/           SD-Importer
│   ├── evaluation/analyses/ einzelne, versionierte Auswertungen
│   └── control/             Laptop-CLI
├── db/raw/migrations/       Schema der Rohdaten-DB
├── db/results/migrations/   Schema der Ergebnis-DB
├── infra/                   mosquitto, grafana, prometheus, chrony, docker
├── simulator/               simulierte Picos für Entwicklung und Tests
├── tests/                   unit, integration, fixtures
├── notebooks/               Exploration und Diagramme für die Thesis
└── data/                    lokale Daten, nicht im Git
```

## 10. Offene Punkte

- Nachrichtenschema `v1` im Detail festlegen, inkl. `seq`-Scopes und der Typen `session`/`annotation`
- Topic-Namen für `session` und `annotation` festlegen
- Spalten der Rohdaten-Tabellen festlegen, Chunk-Intervalle bestimmen
- Datenbankschema der Ergebnis-DB ausarbeiten
- `compose.yaml`: Service `migrate`, eigene DB-Zugangsdaten pro Dienst
- Konkrete Auswertungen und Fehlerrechnung definieren
- Entscheidung Pico-Firmware: eigenes Repo oder `firmware/` in diesem Repo
- Bedarf für ein RTC-Modul bei längerem Offline-Betrieb klären
