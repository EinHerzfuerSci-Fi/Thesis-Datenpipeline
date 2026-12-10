# Architektur der Datenpipeline

Stand: 2026-10-02

## 1. Ziel und Umfang

Mehrere Raspberry Pi Picos erfassen Messdaten, Logs und Telemetrie. Jeder Pico liefert seine Daten auf zwei Wegen:

- **live per MQTT** über das Netzwerk
- **nachträglich per SD-Karte** als JSONL-Datei

Die Pipeline nimmt beide Wege an, speichert die Rohdaten unverändert und getrennt nach Quelle, wertet abgeschlossene Messreihen aus und legt die Ergebnisse in einer eigenen Datenbank ab. Grafana zeigt die Telemetrie der Picos und der Pipeline sowie erste Auswertungen.

Die Pico-Firmware ist nicht Teil dieses Repos. Die Schnittstelle zur Firmware ist das Nachrichtenschema aus dem Spec-Repo, eingebunden als Submodul [`external/Thesis-Datenspec`](../external/Thesis-Datenspec/).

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

    MI & SI -- Originale --> RAW[(Rohdaten-DB<br/>PostgreSQL + TimescaleDB)]
    RAW -- raw_messages --> PROC[Verarbeitung<br/>processor]
    PROC -- Daten- und Metatabellen --> RAW
    RAW -- Messreihe beendet / SD importiert --> EV[Auswertung]
    EV --> RES[(Ergebnis-DB<br/>PostgreSQL)]
    EV -. Zeitkorrektur-Kopie .-> RAW
    EV --> PQ[(Parquet-Archiv)]

    RAW & RES --> G[Grafana]
    MI & SI & PROC & EV -- Metriken --> PR[Prometheus] --> G
```

### Grundprinzipien

1. **Ein Datenformat** für MQTT und SD. Dadurch gibt es nur einen Parser.
2. **Jeder Datensatz ist eindeutig identifizierbar** über `device_id` + `seq` im jeweiligen Scope (Messreihe oder Boot, siehe §3). Darauf beruhen der Betrieb mehrerer Picos, die Deduplizierung und der Abgleich MQTT ↔ SD.
3. **Rohdaten sind unveränderlich.** MQTT- und SD-Daten werden nebeneinander gespeichert, nicht zusammengeführt. Die Quelle wird mitgespeichert. Die Datenbank erzwingt das über Rollenrechte.
4. **Die Auswertung ist eine Einbahnstraße.** Sie liest nur Rohdaten, schreibt nur Ergebnisse und ist versioniert. Einzige Ausnahme: eine Kopie der Zeitkorrektur-Parameter in `clock_corrections` (§4.2).
5. **Der Pico entscheidet selbst.** Die Dauer einer Messreihe überwacht er lokal. Netzwerk und Laptop sind für den Ablauf nicht notwendig.
6. **Erst sichern, dann verarbeiten.** Die Ingest-Dienste speichern nur das Original. Parsen und Fachlogik laufen getrennt davon in der Verarbeitung, dem einzigen Schreiber der Daten- und Metatabellen (ELT, [ADR 0003](adr/0003-ingest-elt.md)).

## 3. Datenmodell der Nachrichten

Die verbindliche Definition sind die Pydantic-Modelle im Paket `datenspec` aus dem Schema-Repo, eingebunden als Submodul `external/Thesis-Datenspec` (Pfadquelle in `pyproject.toml`; der Stand ist der Commit des Submoduls, derzeit v1.0.0). Die daraus erzeugten JSON-Schemas liegen dort unter [`schemas/`](../external/Thesis-Datenspec/schemas/). Die Nachrichten tragen Schema-Version `v` = 3 (seit v0.6.0; v0.3.0 bis v0.5.0 hatten `v2` direkt geändert, weil es noch keine Daten gab). `data` und `run`-Start verlangen `v` = 3, alle anderen Typen nehmen 2 und 3. Hier nur der Aufbau. Die Zuordnung der Felder zu DB-Spalten steht in [ADR 0002](adr/0002-rohdaten-db-spalten.md).

### Header jedes Pico-Datensatzes

| Feld | Bedeutung | DB-Spalte |
|---|---|---|
| `v` | Schema-Version | – (nur in `raw_messages`) |
| `k` | Art des Datensatzes, siehe unten | Zieltabelle |
| `dev` | Hardware-ID des Picos, 16 Hex-Zeichen | `device_id` |
| `fw` | Firmware-Version | `boots.fw` |
| `boot` | Neustart-Zähler, im Flash gespeichert | `boot_id` |
| `run` | ID der Messreihe, Zähler im Flash, pro Gerät eindeutig; `null` außerhalb von Messreihen | `run_id` |
| `seq` | fortlaufende Nummer, Scope siehe unten | `seq` |
| `up` | monotone Sekunden seit Boot, ms-Auflösung | `uptime_ms` |
| `ts` | Unix-Sekunden UTC, `null` solange nicht synchronisiert | `ts_device_reported` |

Eingesetzt wird der Raspberry Pi Pico 2. `ts` wird in ganzen Sekunden übertragen, ms-Auflösung hat nur `up` (siehe §4.2). `up` darf nicht überlaufen; falls die verwendete Zeitquelle (z. B. `time.ticks_ms()` in MicroPython) periodisch umbricht, führt die Firmware einen eigenen, fortlaufenden Zähler.

### Datentypen

**Vom Pico** (mit Header):

| `k` | Inhalt | `seq`-Scope | Tabelle |
|---|---|---|---|
| `data` | ein Messzyklus: DHT22, DS18B20, Liste der TCS3448-Messungen | pro Messreihe | `measurements`, `tcs_captures` |
| `run` | `ev: start` (geplante Dauer, `session`, `cmd_id`) bzw. `ev: end` (`reason`, `n_data`, `cmd_id`) | pro Boot | `runs` |
| `tele` | Gesundheits-Snapshot (~60 s): RAM, CPU-Temperatur, WLAN, MQTT, SD, Puffer, NTP-Status | pro Boot | `telemetry` |
| `alert` | Alarmwechsel (`raised`/`cleared`) mit Wert, Schwelle, Schwere, `ref_seq`; auch außerhalb von Messreihen (`run` und `ref_seq` `null`, seit v0.5.0) | pro Boot | `alerts` |
| `err` | Fehler eines Firmware-Moduls: `module`, `reason`, `code` | pro Boot | `errors` |
| `log` | Log-Level, Modul und Nachricht | pro Boot | `logs` |
| `ack` | Bestätigung eines Befehls: `cmd_id`, `res` (`ok`/`rejected`/`error`) | pro Boot | `command_acks` |
| `info` | Konfiguration eines Boots, einmal pro Boot, retained | pro Boot | `boots` |

**Vom Laptop** (ohne Pico-Header, nur MQTT):

| `k` | Inhalt | Schlüssel | Tabelle |
|---|---|---|---|
| `cmd` | `act: start` (`dur`, `session`, `profile`) bzw. `act: stop` (`run`) | `id` (UUID) | `commands` |
| `session` | Session mit Titel und Art (`variety`) | `id` (UUID) | `sessions` |
| `annotation` | zeitgestempelte Notiz zu Pico, Messreihe oder Session | `id` (UUID) | `annotations` |
| `tag` | Key/Value-Tag zu einer Messreihe; `value = null` löscht | `id` (UUID) | `run_tags` |

Einen eigenen Sync-Typ gibt es nicht; die letzte Synchronisation steht in `tele.ntp`.

`seq` zählt **pro Typ**, damit sich Verluste je Typ direkt erkennen lassen und Typen mit nur einem Übertragungsweg keine Scheinlücken erzeugen. Messwerte gibt es nur in Messreihen und zählen daher pro Messreihe ab 0, alle anderen Typen pro Boot. Unique-Key laut Schema: `(dev, run, seq)` für `data`, `(dev, boot, k, seq)` sonst. `run_end.n_data` nennt die Anzahl der `data`-Datensätze; ihre `seq` laufen von 0 bis `n_data − 1`. Ein Neustart beendet eine laufende Messreihe.

Ändert sich das Format brechend, entsteht eine neue Schema-Version. Die Änderungen `v1` → `v2` stehen in [ADR 0002](adr/0002-rohdaten-db-spalten.md#schemaänderungen-v1--v2). Die Änderungen zu `v3` stehen in [ADR 0002](adr/0002-rohdaten-db-spalten.md#schemaänderungen-in-datenspec-v060-schema-v3). Mit `v1` wurden nie Daten erzeugt; die `v2`-Daten von Firmware 1.0.0 wurden mit dem Wechsel auf `v3` bewusst verworfen und die Roh-DB mit `datenspec` 1.0.0 ein letztes Mal neu angelegt (2026-10-30); `v2`-`data` und -`run`-Starts lehnt der Parser ab. Ab `v3` muss er jede Version lesen können, in der Daten vorliegen, damit ältere SD-Karten importierbar bleiben; Migrationen nur noch vorwärts.

## 4. Komponenten

### 4.1 MQTT-Broker (Mosquitto)

Die Topics sind in `datenspec.topics` (`TOPICS`) definiert (eine Quelle für die Konstanten der Firmware und die AsyncAPI-Beschreibung). Alle mit QoS 1.

| Topic | Payload (`k`) | Sender → Empfänger | Retained |
|---|---|---|---|
| `thesis/<device_id>/data` | `data` | Pico → Pipeline | nein |
| `thesis/<device_id>/tele` | `tele` | Pico → Pipeline | nein |
| `thesis/<device_id>/alert/<alarm_id>` | `alert` | Pico → Pipeline | **ja**, ein Sub-Topic pro Alarm hält dessen aktuellen Zustand |
| `thesis/<device_id>/err` | `err` | Pico → Pipeline | nein |
| `thesis/<device_id>/log` | `log` | Pico → Pipeline | nein |
| `thesis/<device_id>/info` | `info` | Pico → Pipeline | **ja** |
| `thesis/<device_id>/run` | `run` | Pico → Pipeline | nein |
| `thesis/<device_id>/status` | Klartext `online` / `offline` (Last Will) | Pico → Pipeline | **ja** |
| `thesis/<device_id>/cmd` | `cmd` | Laptop → Pico | nein |
| `thesis/all/cmd` | `cmd` | Laptop → alle Picos | nein |
| `thesis/<device_id>/cmd/ack` | `ack` | Pico → Pipeline | nein |
| `thesis/laptop/session` | `session` | Laptop → Pipeline | nein |
| `thesis/laptop/annotation` | `annotation` | Laptop → Pipeline | nein |
| `thesis/laptop/tag` | `tag` | Laptop → Pipeline | nein |

`all` und `laptop` können nicht mit einer `device_id` kollidieren, weil diese aus 16 Hex-Zeichen besteht.

- QoS 1 mit persistenter Session. Duplikate sind unkritisch, weil `seq` bzw. die UUID sie erkennbar macht. In `raw_messages` bleiben sie erhalten, damit sich die Duplikatrate messen lässt.
- **Retained-Nachrichten** (`info`, `alert/<alarm_id>`, `status`) stellt der Broker bei jedem (Re-)Connect des Ingestors erneut zu. Sie landen als weiterer Empfang in `raw_messages`; in den Datentabellen verhindert der Unique-Key doppelte Zeilen.
- Jeder Pico hat eine eigene Client-ID.
- Last Will & Testament meldet, wenn ein Pico offline geht.
- **Warteschlange und Persistenz** ([ADR 0006, I9](adr/0006-mqtt-ingest.md#i9-broker-konfiguration)): bis 512 MiB pro Client (bei 3 Nachrichten/s ~35 h Ausfall des Ingestors), Sessions ohne Verbindung verfallen nach 7 Tagen. Die Persistenz wählt `MQTT_PERSISTENCE` in `.env` (`sqlite` Standard, `snapshot`, `none`); `infra/mosquitto/start.sh` hängt die Zeilen beim Start an `mosquitto.conf` an, weil Mosquitto keine Umgebungsvariablen kennt.
- **Zugriffsschutz** ([ADR 0007](adr/0007-mqtt-zugriff.md)): Anmeldung mit Passwort und ACLs (`infra/mosquitto/acl`), Schalter `MQTT_AUTH` (`on` Standard, `off` nur für Entwicklung, mit Warnung). Ein Benutzer je Pico (Benutzername = `device_id`), der nur unter seiner eigenen ID schreibt und nur seine Befehle sowie `thesis/all/cmd` liest; `ingestor` liest `thesis/#`; `laptop` schreibt Befehle und `thesis/laptop/…` und liest mit; `healthcheck` liest nur die Betriebszeit. Passwörter aus `.env`, gehasht von `uv run tools/dev.py mqtt-users`. Vorerst ohne Verschlüsselung; Client-IDs sind frei (Risiko der Session-Übernahme bewusst akzeptiert).

### 4.2 Zeitsynchronisation

Die interne RTC des Picos verliert beim Stromausfall die Zeit, und der Quarz driftet. Deshalb:

- **Lokaler NTP-Server** (chrony) **(angepasst durch ADR 0010)** als Compose-Dienst `chrony` auf UDP 123 des Pipeline-Hosts ([ADR 0010](adr/0010-zeitserver.md)). Er gleicht sich optional mit dem Internet ab (`NTP_UPSTREAM`, Standard die Server der PTB) und rechnet dabei die Abweichung der Docker-VM-Uhr heraus (`chronyd -x`); ohne Internet antwortet er mit der Uhr des Hosts als Stratum 10. Die Picos brauchen kein Internet.
- **Der Host schläft während Messungen nicht** (ADR 0010, D): Im Ruhezustand steht die Uhr der Docker-VM, danach lieferte der Zeitserver im Test 13 s lang eine um 26 s falsche Zeit als synchronisiert aus.
- Der Pico synchronisiert beim Boot und danach periodisch, etwa alle 10–30 Minuten.
- Einen eigenen Sync-Datensatz gibt es nicht. `tele.ntp` meldet `last_up` (Uptime der letzten erfolgreichen Synchronisation) und `last_corr` (dabei angewendete Korrektur), per MQTT und auf der SD-Karte.
- Eine Messreihe startet möglichst nach erfolgreicher Synchronisation, ist aber auch ohne erlaubt.

**Unsynchronisierte Zeitstempel.** Ohne Synchronisation sendet der Pico `ts = null`. Weil `ts_device` die Zeitspalte der Hypertables ist und nicht leer sein darf, speichert der Ingest drei Spalten:

| Spalte | Bedeutung |
|---|---|
| `ts_device` | beste bekannte Zeit, Zeitspalte der Hypertable |
| `ts_device_reported` | vom Pico gemeldeter Originalwert |
| `ts_quality` | `synced` oder `estimated` |

Bei der Verarbeitung ist `ts_device` = `ts`, also sekundengenau. Fehlt `ts`, wird geschätzt: `ts_device = boots.ts_anchor + up`. Den Anker setzt die Verarbeitung bei der ersten verarbeiteten Nachricht eines Boots (`raw_messages.ts_received − up`; bei SD-Zeilen ist `ts_received` der Import-Zeitpunkt) und ändert ihn nie; so ist die Schätzung für denselben Datensatz immer gleich, und Duplikate werden trotz `ts_device` im Schlüssel erkannt. Für reine SD-Messreihen ist diese Schätzung grob, bis das Korrekturmodell greift.

**Zeitkorrektur.** Die ms-genaue und driftkorrigierte Zeit entsteht erst in der Auswertung, auch für Daten, die nur auf der SD-Karte liegen:

- Zwischen zwei Synchronisationen gilt `Wall-Clock = up + C` mit festem Versatz C. Jeder Datensatz mit `ts` grenzt C ein: `ts − up ≤ C < ts + 1 − up`. Nach wenigen Sekunden ist C auf wenige ms bestimmt.
- Die Abschnittsgrenzen liefert `tele.ntp.last_up` exakt, den Drift zwischen zwei Synchronisationen `tele.ntp.last_corr`.
- Die Auswertung speichert C (und ggf. Drift) pro Abschnitt versioniert in der Ergebnis-DB. Verschiedene Korrekturmethoden lassen sich so vergleichen.
- Sie kopiert die Parameter zusätzlich in die Tabelle `clock_corrections` der Rohdaten-DB. Das ist die einzige Stelle, an der die Auswertung in die Rohdaten-DB schreibt. Die Kopie ist ein periodischer Abgleich: Fehlende Korrekturen werden nachkopiert, Boots, die es noch nicht gibt, beim nächsten Lauf. So füllt sich die Tabelle auch nach einem Neuaufbau wieder ([ADR 0003, F3](adr/0003-ingest-elt.md#f3-clock_corrections-abgleich-durch-evaluator)).
- Eine View in der Rohdaten-DB wendet die neueste Korrektur an (`up + C`), damit Grafana korrigierte, ms-genaue Zeit anzeigen kann. Ohne Korrektur zeigt Grafana sekundengenaue Zeit.
- Die Rohdaten selbst werden nie geändert.

Für längeren Offline-Betrieb wäre ein externes RTC-Modul mit Batterie (z. B. DS3231) die robuste Ergänzung.

### 4.3 Steuerung vom Laptop

Die Laptop-CLI (`src/pipeline/control/`) sendet `start`- und `stop`-Befehle über MQTT.

- **Start** (`act: start`): mit `dur`, optional einer gemeinsamen `session` für mehrere Picos und einem Messprofil `profile` (seit `datenspec` v0.4.0). `dur = null` bedeutet die Standarddauer aus der Pico-Konfiguration, `profile = null` das Standardprofil des Picos; ein unbekanntes Profil lehnt der Pico ab (`ack` mit `res: rejected`). Die `run`-ID vergibt der Pico.
- **Messprofile:** Der Pico hält seine Profile (Name → Messintervall und Ablauf des TCS3448-Zyklus) in einer Datei; `info.profiles` nennt die Namen und das Standardprofil. Der Start-Datensatz der Messreihe trägt das genutzte Profil und dessen Einstellungen (`cfg`), seit v0.5.0 auch die Gain-Regelung (`cfg.capture.gain_control`: `fixed`, `ams` oder `dark` mit den erlaubten Stufen), seit v0.6.0 die Schritte des Zyklus mit eigenem Timing (`cfg.capture.captures`: `ill`, `gap_ms`, `settle_ms`, `delay_ms`, `on_ms`; `delay_ms > 0` ist eine gated Aufnahme im Dunkeln nach dem Puls); sie landen in `runs` und `run_captures`.
- **Stopp** (`act: stop`): nennt `run`. Passt sie nicht zur laufenden Messreihe, lehnt der Pico ab (`ack` mit `res: rejected`).
- Jeder Befehl trägt eine eindeutige `id` (UUID). Jeder Pico, der ihn erhält, antwortet mit einem `ack` (`cmd_id`, `res`); bei `thesis/all/cmd` also ein Ack pro Pico. Der `run`-Datensatz nennt die `cmd_id`, die ihn ausgelöst hat.
- **Befehle werden nie retained gesendet**, sonst würde ein alter Stopp nach einem Reconnect die nächste Messreihe beenden.
- Die Pipeline schreibt alle Befehle und Acks mit. So ist nachvollziehbar, wer wann gestoppt hat.
- **Sessions, Annotationen und Tags** legt die CLI ebenfalls über MQTT an (Typen `session`, `annotation` und `tag`). Der MQTT-Ingestor landet sie an, die Verarbeitung schreibt sie in die Tabellen. Die CLI braucht dadurch keinen DB-Zugang, und es bleibt bei einem Schreibweg.

Später kann ein Control-Service mit REST-API und Web-Oberfläche dazukommen. Das Befehlsformat bleibt dabei gleich.

### 4.4 Ingest

Der Ingest folgt ELT ([ADR 0003](adr/0003-ingest-elt.md)): Die Ingest-Dienste sichern nur das Original und parsen nichts. Parsen, Mapping und Fachlogik laufen getrennt davon in der Verarbeitung (`processor`), dem einzigen Schreiber der Daten- und Metatabellen. Ein Fehler in der Fachlogik verhindert so nie das Speichern der Originale, und nach einer Korrektur lassen sich alle Nachrichten neu verarbeiten.

**MQTT-Ingestor** (`src/pipeline/ingest_mqtt/`)

- Abonniert `thesis/+/#`, dadurch nimmt er neue Picos ohne Konfiguration an; das Abo umfasst auch `thesis/all/cmd` und `thesis/laptop/#`. **(angepasst durch ADR 0007)** Am Broker muss ein neuer Pico angelegt sein (`MQTT_PICO_<id>` in `.env`, `uv run tools/dev.py mqtt-users`). Der Ingestor meldet sich als `ingestor` an.
- Schreibt jede empfangene Nachricht unverändert in `raw_messages`, mit `topic`, `source = mqtt`, `ts_received`, `mqtt_dup`, `mqtt_retained` und ggf. `decode_note`.
- **(angepasst durch ADR 0004)** Schreibt eigene Ereignisse in `ingest_events`: Start und Stopp des Prozesses, Verbindung zum Broker hergestellt (mit `session_present`) bzw. getrennt. Die View `ingest_connections` berechnet daraus die Verbindungsintervalle, inklusive Abstürzen und verlorener Ereignisse ([ADR 0004, G2](adr/0004-logging.md#g2-ingest_events)).
- **Aufbau** ([ADR 0006](adr/0006-mqtt-ingest.md), umgesetzt nach [`plan-mqtt-ingest.md`](plan-mqtt-ingest.md)): MQTT v5 mit fester Client-ID und persistenter Session (7 Tage, `Receive Maximum` 2000). Der paho-Netzwerkthread legt Nachrichten und Verbindungsereignisse nur in eine Queue; ein Writer-Thread schreibt Micro-Batches (spätestens 1 s oder 1000 Nachrichten) per `COPY` in einer Transaktion und sendet erst danach die PUBACKs, in Empfangsreihenfolge und nur für Nachrichten der aktuellen Verbindung.
- `device_id` kommt nur aus Topics, die ein Pico sendet; bei Befehlen und Laptop-Topics bleibt sie leer. Der Inhalt wird nicht geparst.
- **Fehler:** DB weg → neu verbinden und denselben Batch wiederholen, nichts bestätigen; eine abgelehnte Zeile → Ersatzzeile mit Base64-Payload; Schema-, Rechte- oder Programmfehler → 5 Versuche, dann Ende; übernimmt eine zweite Instanz die Session, beendet sich die erste. Beim Stopp (SIGTERM) leert er die Queue, trennt sich und schreibt `disconnected` vor `stop`.

**SD-Importer** (`src/pipeline/sd_import/`)

- Aufruf per CLI oder über einen überwachten Ordner (`data/sd_inbox/`). **(angepasst durch ADR 0012)** Dienst `sd-importer` für die Inbox (watchdog-Ereignisse und Polling, `*.part` und noch wachsende Dateien werden abgewartet) und eine CLI, die direkt importiert: `tools/dev.py sd-import <pfad>` startet sie im Container, den Pfad nur lesend eingebunden. Später ein Import aus Grafana über einen HTTP-Endpunkt im `sd-importer` ([ADR 0012, A](adr/0012-sd-importer.md#a-betrieb)).
- Berechnet einen Hash der Datei. Dieselbe Datei wird nicht zweimal importiert. **(angepasst durch ADR 0012)** Eine schon bekannte Datei wandert aus der Inbox nach `data/sd_inbox/known/`.
- Legt die Originaldatei im Archiv ab (`data/archive/`). **(angepasst durch ADR 0012)** Reihenfolge: Archiv (atomar, `<Importdatum>/<Hash-Präfix>_<Originalname>`, schreibgeschützt) → DB-Transaktion → aus der Inbox löschen. Die Karte selbst wird nie verändert.
- Schreibt die `imports`-Zeile (Status `landed`) und alle Zeilen der Datei in `raw_messages` (`source = sd`, `import_id`, `line_no`) in **einer** Transaktion. Ein Absturz hinterlässt nichts, ein neuer Versuch klappt. Nur eine Datei, die sich gar nicht lesen lässt, bekommt `failed`, mit dem Grund in `imports.error` (**angepasst durch ADR 0004**). **(angepasst durch ADR 0012)** `failed` nur noch bei „Datei leer“; eine unlesbare Datei hat keinen Hash, bleibt liegen und wird erneut versucht.
- Ungültige Bytes (z. B. Nullbytes am Ende nach einem Stromausfall) werden ersetzt bzw. entfernt und in `decode_note` vermerkt. **(angepasst durch ADR 0012)** Leere Zeilen (auch nach dem Entfernen der NUL-Bytes) werden übersprungen; angenommen werden nur `*.jsonl` ohne versteckte Dateien (`._*`).

**Verarbeitung** (`processor`, `src/pipeline/processing/`)

- **Aufbau** ([ADR 0009](adr/0009-processor.md), umgesetzt nach [`plan-processor.md`](plan-processor.md)): Batches bis 1000 Nachrichten in einer Transaktion, Logik im Speicher, `COPY` direkt in die Zieltabellen; lehnt die DB einen Batch ab, wird halbiert, bis die Nachricht gefunden ist (`error`/`db`). Abgeholt wird im Sekundentakt über ein Fenster von 10 min, dazu volle Durchläufe beim Start, nach jedem Neuverbinden und stündlich, sortiert nach `(ts_received, id)`. Nur eine Instanz (Advisory-Lock; eine zweite wartet). Kopien erkennt er über eine Suche in `raw_processing`, bevor er schreibt.

- Holt Nachrichten aus `raw_messages`, die noch keine Zeile in `raw_processing` haben, und schreibt für jede die Datentabellen und ihre Stand-Zeile in derselben Transaktion: `result`, ggf. `error_stage`/`error_code`/`error`, den Schlüssel des Datensatzes und bei Duplikaten `duplicate_of`.
- Ein Parser und Validator (`datenspec`) für beide Wege; `source` und `ts_received` kommen aus `raw_messages`.
- Legt unbekannte Picos beim ersten Kontakt in `devices` an, unbekannte Boots als Platzhalter in `boots`, bis `info` eintrifft. Das Ziel eines Befehls ergibt sich aus dem Topic (`thesis/all/cmd` → alle).
- Trifft eine unbekannte `run_id` ein (z. B. weil der Beginn der Messreihe verloren ging), legt sie eine Platzhalter-Messreihe an. Ein späterer Beginn, etwa von der SD-Karte, ergänzt sie. Genauso bei einer unbekannten `session_id`: Platzhalter in `sessions`, bis die `session`-Nachricht eintrifft. Platzhalter, die nach einer Frist noch offen sind, zeigt Grafana an.
- Schreibt einen `data`-Datensatz in `measurements` und seine TCS3448-Messungen in `tcs_captures`, in derselben Transaktion.
- Speichert nur, was aus Nachrichten folgt: `runs.state` ist `running` oder `finished`. Ob eine Messreihe ohne empfangenes Ende in Wahrheit beendet ist, berechnet die View `runs_current` (§5); einen Timeout-Job gibt es nicht.
- Setzt Pipeline-Zeitstempel (`first_seen`, `created_at`, `run_events.ts`) auf `ts_received` der auslösenden Nachricht, damit ein Neuaufbau dieselben Tabellen ergibt. Handgepflegte Daten liegen in eigenen Tabellen (`device_notes`, `run_notes`), die ein Neuaufbau nicht anfasst; Tabellen von `processor` werden nie von Hand geändert ([ADR 0003, F](adr/0003-ingest-elt.md#f-neuaufbau)).
- Schließt SD-Importe ab: Hat jede Zeile eines `landed`-Imports eine Stand-Zeile, setzt sie den Endstatus (`complete`, wenn der Ende-Datensatz vorhanden und die letzte Zeile nicht abgeschnitten ist, sonst `incomplete`), `sd_imported_at` der Messreihe und das Ereignis `sd_import` in `run_events`.
- Fehlerhafte Nachrichten halten die Verarbeitung nicht an: Deterministische Fehler bekommen `result = error`; das gilt auch für unerwartete Ausnahmen im eigenen Code, mit der voll qualifizierten Ausnahmeklasse als `error_code` und dem Stacktrace im Log (**angepasst durch ADR 0004**, [A2](adr/0004-logging.md#a2-unerwartete-ausnahmen-im-eigenen-code)). Vorübergehende Fehler (z. B. DB-Verbindung weg) erzeugen keine Stand-Zeile, die Nachricht wird wiederholt.
- **Duplikate:** Gleicher Schlüssel aus derselben `source` ergibt `duplicate` (gleicher Inhalt) bzw. `conflict` (anderer Inhalt); der Datensatz wird nicht erneut geschrieben. Ein Datensatz, der bereits per MQTT vorliegt, ist in der SD-Kopie **kein** Duplikat: MQTT- und SD-Kopie werden bewusst nebeneinander gespeichert. Die zweite Quelle von `run` und `info` bekommt `superseded`.
- Unique-Keys pro Tabelle machen die Verarbeitung idempotent:
  - `measurements`: `(device_id, run_id, seq, source, ts_device)`
  - `tcs_captures`: `(device_id, run_id, seq, capture_idx, source, ts_device)`
  - `telemetry`: `(device_id, boot_id, seq, source, ts_device)`
  - `alerts`, `errors`, `logs`, `command_acks`: `(device_id, boot_id, seq, source)`
  - In Hypertables muss `ts_device` im Schlüssel stehen; der feste Anker pro Boot macht die geschätzte Zeit für denselben Datensatz reproduzierbar.
  - `boots`: `(device_id, boot_id)`
  - `commands`: `cmd_id`; `command_acks` zusätzlich `UNIQUE (cmd_id, device_id, source)`
- Ihr Verzug (älteste unverarbeitete Nachricht, View `processing_backlog`) wird überwacht.

### 4.5 Auswertung

Der Auswertungs-Service (`src/pipeline/evaluation/`) fragt periodisch nach Messreihen, die beendet sind, aber für ihren aktuellen Datenstand noch keine Auswertung in der Ergebnis-DB haben. Eine Message-Queue ist nicht nötig.

**Ablauf:**

1. Bei `effective_state` = `finished` bzw. `aborted` (View `runs_current`, §5): erste Auswertung, nur mit den MQTT-Daten. Die Ergebnisse sind sofort in Grafana sichtbar. Wann bei `overdue` ausgewertet wird, ist offen.
2. Sobald `sd_imported_at` gesetzt ist: zweite Auswertung, inklusive Abgleich MQTT ↔ SD. **(angepasst durch ADR 0013)** Der Abgleich MQTT ↔ SD läuft getrennt davon je Boot statt je Run: Alle 4 Stunden prüft der `evaluator`, welche Boots einen abgeschlossenen SD-Import ohne Ergebnis für ihren Datenstand haben, und vergleicht sie mit allen SD-Kopien des Boots; ob ein Datensatz auf der Karte sein müsste, folgt aus `telemetry.sd_state`, für Messreihen mit Ende zusätzlich aus `n_data`; Zusammenfassung in der Ergebnis-DB, Details als Parquet ([ADR 0013](adr/0013-abgleich-mqtt-sd.md)).

**Inhalte der ersten Auswertungen:**

- Vollständigkeit: fehlende `seq`, Duplikate
- Übertragungslatenz: `ts_received − ts_device`
- Wertabweichungen zwischen MQTT und SD
- Zeitkorrektur über `tele.ntp` und die `ts`-Werte der Datensätze
- Statistik und Fehlerrechnung pro Messreihe

**Prinzipien:**

- Liest nur aus der Rohdaten-DB, schreibt nur in die Ergebnis-DB. Ausnahme: die Kopie der Zeitkorrektur-Parameter in `clock_corrections` (§4.2).
- Lädt eine Messreihe gefiltert nach `device_id`, `run_id` **und** ihrem Zeitraum aus `runs`, damit TimescaleDB nur die betroffenen Chunks liest.
- Jedes Ergebnis speichert `analysis_version` (Version der Analyse + Git-Commit) und die verwendeten Parameter. Alte Messreihen lassen sich mit neuen Versionen erneut auswerten, die Ergebnisse stehen nebeneinander.
- Jede Messreihe wird mit pandas in den Arbeitsspeicher geladen. Bei ≤ 10 Hz passt selbst eine 24-Stunden-Messreihe (~864.000 Zeilen) problemlos.
- Rohdaten und Ergebnisse jeder Messreihe werden zusätzlich als Parquet exportiert (`data/exports/`).

## 5. Lebenszyklus einer Messreihe

Der Zustand einer Messreihe besteht aus zwei unabhängigen Teilen, die getrennt gespeichert werden.

**Ende der Messreihe:** Gespeichert wird nur, was aus Nachrichten folgt (`runs.state`, `runs.end_reason`). Die View `runs_current` berechnet daraus `effective_state` ([ADR 0003, G](adr/0003-ingest-elt.md#g-ende-einer-messreihe-aborted-und-overdue-berechnet)):

```mermaid
stateDiagram-v2
    [*] --> running: Beginn (oder Platzhalter)
    running --> finished: Ende (duration / manual / error)
    running --> overdue: Frist abgelaufen (berechnet)
    running --> aborted: neuerer Boot / neuere Messreihe (berechnet)
    overdue --> aborted: Beleg kommt hinzu
    overdue --> finished: Ende kommt nachträglich
    aborted --> finished: Ende kommt nachträglich (z. B. per SD-Import)
```

| `effective_state` | Bedingung |
|---|---|
| `finished` | `runs.state = 'finished'` |
| `aborted` | läuft, und vom selben Pico gibt es einen neueren Boot oder eine neuere Messreihe (sicher beendet) |
| `overdue` | läuft, kein Beleg, und `created_at` + geplante Dauer + 20 min ist überschritten (wahrscheinlich beendet) |
| `running` | sonst |

`state` und `end_reason` passen immer zusammen (`running` ohne Grund, `finished` mit `duration`/`manual`/`error`); ein `CHECK` in `runs` erzwingt das. Messreihen ohne geplante Dauer werden nie `overdue`, nur per Beleg `aborted`.

**Verarbeitungsstand:**

| Frage | Wo gespeichert |
|---|---|
| SD-Daten importiert? | `runs.sd_imported_at` in der Rohdaten-DB |
| Ausgewertet, mit welcher Version und welchem Datenstand? | nur in der Ergebnis-DB (`evaluations`) |

Jede gespeicherte Zustandsänderung (Start, Ende) und jeder SD-Import wird mit Zeitpunkt, altem und neuem Zustand und Auslöser in `run_events` festgehalten. Berechnete Zustände (`overdue`, `aborted`) stehen dort nicht.

| `end_reason` | Auslöser |
|---|---|
| `duration` | geplante Dauer erreicht |
| `manual` | Stopp-Befehl vom Laptop (mit `cmd_id`) |
| `error` | Fehler auf dem Pico (Sensor, SD voll, …) |

Eine abgebrochene Messreihe wird trotzdem ausgewertet, ist aber als solche gekennzeichnet. Kommt ihr Ende später doch noch an, zeigt die View `finished`, und sie wird mit dem neuen Datenstand erneut ausgewertet.

## 6. Datenhaltung

| | Rohdaten-DB | Ergebnis-DB | Parquet-Archiv |
|---|---|---|---|
| **Technik** | PostgreSQL + TimescaleDB | reines PostgreSQL | Parquet-Dateien |
| **Inhalt** | siehe Tabelle unten | `evaluations`, `run_results`, `source_comparison` (**angepasst durch ADR 0013:** je Boot), Zeitkorrekturmodelle | Rohdaten und Ergebnisse je Messreihe (**angepasst durch ADR 0013:** Details des Abgleichs je Boot) |
| **Schreiber** | MQTT-Ingestor und SD-Importer (nur `raw_messages`, `imports`, `ingest_events`), Verarbeitung (alles andere); Auswertung nur `clock_corrections` | Auswertungs-Service | Auswertungs-Service |
| **Besonderheit** | Unveränderlichkeit über Rollenrechte erzwungen, vorerst keine Kompression | Verweise nur über IDs, `JSONB` für flexible Kennwerte | fester Datenstand für Notebooks und Abgabe |

### Tabellen der Rohdaten-DB

Die Entscheidungen samt verworfener Alternativen stehen in [ADR 0001](adr/0001-rohdaten-db.md), die Spalten in [ADR 0002](adr/0002-rohdaten-db-spalten.md), der Ingest in [ADR 0003](adr/0003-ingest-elt.md).

| Tabelle | Art | Inhalt |
|---|---|---|
| `raw_messages` | Hypertable (`ts_received`) | jede empfangene MQTT-Nachricht und SD-Zeile im Original, inkl. Duplikaten, `decode_note`, `import_id` |
| `raw_processing` | Hypertable (`ts_received`) | Verarbeitungsstand pro Nachricht: `result`, Fehler, Schlüssel des Datensatzes, `duplicate_of` ([ADR 0003](adr/0003-ingest-elt.md)) |
| `measurements` | Hypertable (`ts_device`) | ein Messzyklus (`data`): DHT22, DS18B20 |
| `tcs_captures` | Hypertable (`ts_device`) | TCS3448, eine Zeile pro Messung mit Beleuchtung, `gated`, Gain, Rohcounts |
| `telemetry` | Hypertable (`ts_device`) | Gesundheits-Snapshot (`tele`) inkl. NTP-Status |
| `alerts` | normal | Alarmwechsel vom Pico (`alert`) |
| `errors` | normal | Fehler aus Firmware-Modulen (`err`) |
| `logs` | normal | Log-Meldungen der Picos (`log`) |
| `commands`, `command_acks` | normal | Befehle und Acks, ein Befehl kann mehrere Acks haben |
| `devices` | normal | Picos, automatisch angelegt; `last_seen` und Name als View |
| `device_notes`, `run_notes` | normal | von Hand gepflegt: Hardware-Revision und Notizen zu Picos bzw. Messreihen, ohne FK, übersteht einen Neuaufbau |
| `device_status` | normal | Verlauf online/offline aus `status` (Last Will); retained Zustellungen markiert |
| `boots` | normal | Konfiguration pro Boot (`info`): Firmware, Sensoren, LEDs |
| `runs` | normal | Messreihen: Profil und Messablauf (`cfg`), `state` (`running`/`finished`), `end_reason`, `sd_imported_at`, verweist auf `boots`; `aborted`/`overdue` berechnet die View `runs_current` |
| `run_captures` | normal | Schritte des TCS3448-Zyklus je Messreihe mit Timing; `capture_idx` passt zu `tcs_captures` |
| `run_events` | normal | Statushistorie der Messreihen |
| `sessions` | normal | gemeinsam gestartete Messreihen mit Titel |
| `run_tags` | normal | Historie der Key/Value-Tags pro Messreihe (aus `tag`), aktueller Stand per View |
| `annotations` | normal | zeitgestempelte Notizen, in Grafana als Markierungen |
| `imports` | normal | importierte SD-Dateien mit Hash, Status, Zeilenzahl, Grund bei `failed` (`error`, ADR 0004); weitere Zahlen per View |
| `ingest_events` | normal | Start/Stopp und Verbindungen des MQTT-Ingestors zum Broker; Originaldaten, beim Neuaufbau nicht geleert ([ADR 0004](adr/0004-logging.md#g2-ingest_events)) |
| `clock_corrections` | normal | Kopie der Zeitkorrektur-Parameter aus der Ergebnis-DB |

- MQTT- und SD-Daten liegen in denselben Tabellen, unterschieden durch `source`.
- Die Datentabellen verweisen per Fremdschlüssel auf `boots` und `runs`. Bei `telemetry`, `alerts`, `errors` und `logs` ist `run_id` optional.
- Messwerte werden so gespeichert, wie der Sensor sie liefert: DHT22 und DS18B20 physikalisch, TCS3448 als Rohcounts. Die Umrechnung der Rohcounts erfolgt versioniert in der Auswertung.
- Wertelisten (`state`, `end_reason`, `source`, `ts_quality`, `alert_id`, `sev`, Log-Level) sind `text` mit `CHECK`.
- Alle Daten werden dauerhaft aufbewahrt, auch `raw_messages`.

### Entscheidungen

- **PostgreSQL für beide Datenbanken:** eine Abfragesprache, ein Backup-Verfahren, ein Grafana-Datasource-Typ. Die Trennung von Rohdaten und Ergebnissen erfolgt über zwei getrennte Datenbanken.
- **TimescaleDB nur für die Rohdaten:** automatische Partitionierung nach Zeit, `time_bucket` für Grafana-Abfragen, bei Bedarf Kompression älterer Daten und Continuous Aggregates für lange Zeiträume. Der Aufwand beschränkt sich auf ein anderes Docker-Image und wenige Befehle beim Anlegen der Tabellen.
- **Verworfen:** InfluxDB (schwach bei Joins und Metadaten, stille Überschreibung statt Deduplizierung), SQLite und DuckDB (nur ein Schreiber), MongoDB (kein Vorteil, schwache Grafana-Anbindung), pandas als Speicher (nicht persistent, kein Mehrfachzugriff). pandas wird stattdessen in der Auswertung eingesetzt.

### Hinweise zu TimescaleDB

- Unique-Keys auf Hypertables müssen die Zeitspalte enthalten, daher `ts_device` im Deduplizierungs-Schlüssel.
- Zeitspalte für die Aufteilung ist `ts_device` als beste bekannte Gerätezeit (§4.2). `ts_received` wäre beim SD-Import der Importzeitpunkt. Nur `raw_messages` nutzt `ts_received`, weil fehlerhafte Nachrichten kein lesbares `ts_device` haben.
- Chunk-Intervall: 1 Tag für `raw_messages`, `tcs_captures` und `measurements`, 30 Tage für `telemetry` (ADR 0001, D1). Bei 1–3 Picos, 0,25–1 Hz und 16 GB RAM bleibt der aktive Chunk weit unter dem Richtwert von ~25 % des RAM; eine Messreihe liegt in höchstens zwei Chunks. Das Intervall lässt sich später für neue Chunks ändern.
- Kompression und Continuous Aggregates sind vorerst nicht aktiviert. So treffen späte SD-Importe nie komprimierte Chunks. Bei späterer Aktivierung: `segmentby (device_id, run_id, source)` für `measurements` und `tcs_captures`.
- Kompression, Continuous Aggregates und Policies stehen unter der Timescale License (Community Edition). Sie ist für den Eigenbetrieb kostenlos.

## 7. Visualisierung und Telemetrie

**Datenquellen in Grafana:** Rohdaten-DB (mit TimescaleDB-Option), Ergebnis-DB, Prometheus.

**Telemetrie gibt es in zwei Arten:**

- **Pico-Telemetrie** kommt per MQTT und liegt in der Rohdaten-DB.
- **Pipeline-Telemetrie** (Nachrichten pro Sekunde, Parse-Fehler, Import- und Auswertungsdauer) stellen die Services als Prometheus-Metriken bereit. Namen (`pipeline_…`), Labels, Katalog je Dienst, Aufbewahrung (90 Tage), Dashboard und Alarme: [ADR 0005](adr/0005-metriken.md).

**Logs der Pipeline-Dienste** (**angepasst durch ADR 0004**, [ADR 0004](adr/0004-logging.md)): Die Dienste loggen JSON pro Zeile auf stdout, Docker rotiert (Treiber `local`). In Grafana erscheint nur die Anzahl der Meldungen je Level (Prometheus-Zähler `pipeline_log_messages_total{level}`), den Text liest man per `docker logs`. Fehler einzelner Nachrichten stehen nur in `raw_processing`, nicht im Log. Kein Tracing; Kennungen wie `raw_id` und `import_id` stehen in jeder betroffenen Log-Zeile. Loki lässt sich später ohne Codeänderung ergänzen (Alloy über die Docker-API).

**Dashboards:**

1. Flottenübersicht: alle Picos, online/offline (`device_status`), Akku, RSSI, letzte Nachricht, offene Platzhalter
2. Messreihe live, filterbar nach `device_id` und `run_id`
3. Auswertung: Ergebnisse pro Messreihe, Vergleich MQTT ↔ SD
4. Pipeline-Gesundheit: Durchsatz, Fehler, Latenzen, Log-Meldungen je Level, Verbindungen des Ingestors (`ingest_connections`); umgesetzt als `infra/grafana/dashboards/pipeline-gesundheit.json` (ADR 0005, C1)
5. Zeitsynchronisation: Stand je Pico (letzte Synchronisation, Zeit seit Sync, Latenz, Anteil geschätzter Zeitstempel), Verlauf der Zeit seit Sync, Korrektur und Drift je Synchronisation aus `tele.ntp` (Drift = −`last_corr` / Abstand der Synchronisationen, positiv = Uhr läuft vor), Latenz Empfang − Gerätezeit, Zeitanker je Boot mit ihrem Fehler, `clock_corrections_current`; umgesetzt als `infra/grafana/dashboards/zeitsynchronisation.json` (**ADR 0010**), nur aus der Rohdaten-DB, Filter Pico und Quelle

**Annotationen:** Die Tabelle `annotations` wird per SQL-Abfrage als Markierung in Zeitreihen-Diagrammen angezeigt. Die korrigierte Zeit ist über die View mit `clock_corrections` abrufbar.

**Alerts:**

| Alarm | Erkannt von | Grafana-Regel auf |
|---|---|---|
| Schwellwerte (z. B. Temperatur, Luftfeuchte) | Pico, sendet `alert` | `alerts` |
| Pico offline | Broker (Last Will) bzw. Pipeline | `device_status` = `offline` (sofort); zusätzlich ausbleibende Daten in `telemetry` („No data“), falls die Verbindung hängt, ohne dass der Broker sie trennt |
| Datenlücken in einer laufenden Messreihe | Pipeline | Lücken in `measurements.seq` |
| Messreihe ohne empfangenes Ende | Pipeline | `runs_current.effective_state` = `overdue` bzw. `aborted` |
| Fehler in einem Pipeline-Dienst (**ADR 0004**) | Pipeline-Dienste | Zuwachs von `pipeline_log_messages_total` mit `level` = `ERROR` bzw. `CRITICAL` |
| Verzug der Verarbeitung (**ADR 0005**) | Pipeline | `processing_backlog` per SQL **und** `pipeline_processing_backlog_oldest_seconds`, getrennt nach `source` (MQTT > 2 min, SD > 30 min, Startwerte) |
| Verarbeitung angehalten (**ADR 0005**) | `processor` | `pipeline_processing_halted` = 1 |
| Pico ohne Zeitsynchronisation (**ADR 0010**) | Pipeline | je Pico mit MQTT-Telemetrie der letzten 15 min: Zeit seit `tele.ntp.last_up` (nie synchronisiert = seit dem Boot) > 45 min, 5 min lang; `infra/grafana/provisioning/alerting/zeit.yaml` |

## 8. Betrieb

Der gesamte Stack läuft mit Docker Compose:

| Service | Aufgabe |
|---|---|
| `mosquitto` | MQTT-Broker |
| `chrony` | NTP-Server für die Picos (**ADR 0010**) |
| `db-raw` | Rohdaten-DB (TimescaleDB) |
| `db-results` | Ergebnis-DB (PostgreSQL) |
| `migrate` | wendet die Migrationen an, läuft einmal vor den Pipeline-Services |
| `ingestor` | MQTT-Ingestor |
| `sd-importer` | SD-Importer |
| `processor` | Verarbeitung |
| `evaluator` | Auswertungs-Service |
| `grafana` | Visualisierung |
| `prometheus` | Metriken der Services, Aufbewahrung 90 Tage (ADR 0005) |

- Ingestor, Importer, Verarbeitung und Auswertung nutzen dasselbe Image mit unterschiedlichem Startbefehl.
- **(angepasst durch ADR 0010)** chrony läuft als Compose-Dienst mit eigenem kleinen Image aus `infra/chrony/` (Alpine + chrony); Konfiguration und Startskript sind eingebunden wie bei Mosquitto. Während Messungen darf der Host nicht schlafen.
- Grafana-Dashboards und Datasources werden per Provisioning aus dem Repo geladen.
- Zugangsdaten stehen in `.env` (nicht im Git), eine Vorlage in `.env.example`.
- **(angepasst durch ADR 0004)** Konfiguration in drei Teilen: Einstellungen der Pipeline (u. a. `LOG_LEVEL`, `LOG_LEVEL_LIBS`) als Konstanten in `src/pipeline/common/config/pipeline.py` (Änderung erfordert einen neuen Build); Netzwerk (alle Hosts und Ports, `METRICS_PORT`, `config/network.py`) und DB-Zugangsdaten (`config/db.py`) getrennt als Umgebungsvariablen ([ADR 0004, E2](adr/0004-logging.md#e2-konfiguration)).
- **(angepasst durch ADR 0004)** Alle Dienste loggen über den Docker-Treiber `local` mit Rotation: Datenbanken 20 MB × 5, übrige Dienste 10 MB × 3 ([ADR 0004, F](adr/0004-logging.md#f-rotation-der-docker-logs)).

### Befehle für Entwicklung und Betrieb

`tools/dev.py` bündelt die häufigen Schritte, gleich unter macOS, Linux und Windows (nativ, ohne WSL); Aufruf `uv run tools/dev.py <befehl>`, Übersicht mit `--help`.

| Befehl | macht |
|---|---|
| `build` | Image bauen; holt vorher das Submodul `external/Thesis-Datenspec`, falls es fehlt (Warnung, wenn es nicht auf dem festgehaltenen Commit steht), setzt `GIT_COMMIT` aus `git describe --always --dirty` (Bauen mit offenen Änderungen erlaubt, Version trägt dann `-dirty`) |
| `up` | Passwortdatei des Brokers aus `.env` erzeugen (außer bei `MQTT_AUTH=off`), Infrastruktur starten (DBs, Broker, Zeitserver, Grafana, Prometheus) und auf `healthy` warten |
| `mqtt-users` | Benutzer des Brokers aus `.env` übernehmen (`data/mqtt/passwd`), laufenden Broker neu starten ([ADR 0007](adr/0007-mqtt-zugriff.md)) |
| `migrate` | `migrate` im Container ausführen |
| `down` | alle Container stoppen und entfernen, Volumes bleiben |
| `reset-raw-db` | `db-raw` samt Volume löschen, neu starten, migrieren; mit Rückfrage (`--yes` ohne) |
| `rebuild-raw` | Neuaufbau (**ADR 0009**): `processor` stoppen, alle seine Tabellen als `migrator` leeren (`raw_messages` bleibt), `processor` starten; mit Rückfrage (`--yes` ohne) |
| `sd-import` | **(ADR 0012)** SD-Dateien oder Ordner importieren: bindet die Pfade nur lesend unter `/import/<n>` ein und startet den Importer im Container (`sd-importer`, Rolle `ingestor`); eine Zeile je Datei (`landed`, `known`, `failed`, `error`), Exit 1, wenn eine Datei nicht `landed` oder `known` ist; braucht eine laufende Rohdaten-DB (`up`) |
| `check` | `ruff check`, `ruff format --check`, `ty check`, `pytest` |
| `backup`, `restore` | Platzhalter, noch nicht umgesetzt; die Datensicherung läuft über borgmatic ([ADR 0008](adr/0008-backup.md)), ob die Befehle dafür gebraucht werden, ist offen |

Verworfen: `make` (unter Windows nicht vorhanden, Shell-Befehle), `just` (Befehle je System doppelt), poethepoet (zusätzliche Abhängigkeit, Logik trotzdem in Python), getrennte `.sh`/`.ps1`-Skripte. `.gitattributes` erzwingt LF-Zeilenenden, damit Dateien fürs Linux-Image unter Windows nicht mit CRLF ausgecheckt werden.

### Migrationen

Das Schema entsteht aus nummerierten SQL-Dateien in `db/raw/migrations/` und `db/results/migrations/` (`001_…sql`, …), nur vorwärts. Ein kleines Python-Skript im Paket `pipeline` wendet sie an:

1. **Bootstrap als Superuser:** `db/raw/bootstrap.sql` (idempotent, außerhalb der Migrationshistorie) legt Extension und Rollen an und macht `migrator` zum Owner der Datenbank; danach setzt das Skript die Passwörter aus `.env`.
2. **Migrationen als `migrator`:** jede fehlende Datei in einer eigenen Transaktion, Stand und SHA-256 in `schema_migrations`; eine geänderte, bereits angewendete Datei bricht den Lauf ab.

Das Dockerfile kopiert `db/` ins Image (`/app/db`), damit der Service `migrate` ohne eingebundene Volumes auskommt; der Pfad ist im Skript konfigurierbar. Die Pipeline-Services starten erst, wenn `migrate` erfolgreich durchgelaufen ist (`service_completed_successfully`). `docker-entrypoint-initdb.d` ist dafür ungeeignet, weil es nur auf ein leeres Volume läuft. Details in [ADR 0001, E1](adr/0001-rohdaten-db.md#e1-migrationen-eigenes-skript).

### Rollen der Rohdaten-DB

Jeder Dienst hat eine eigene Rolle mit eigenen Zugangsdaten. Die Unveränderlichkeit der Rohdaten wird über Rechte erzwungen.

| Rolle | Rechte |
|---|---|
| `migrator` | eigene Rolle, Owner der Datenbank und aller Objekte, DDL, Neuaufbau, Pflege von `device_notes` und `run_notes`; keine Handänderungen an Tabellen von `processor` |
| `ingestor` | MQTT-Ingestor und SD-Importer: nur `INSERT` auf `raw_messages`, `imports` und `ingest_events` (ADR 0004) |
| `processor` | Verarbeitung: `INSERT` + `SELECT` auf die Daten- und Metatabellen und `raw_processing`; `UPDATE` nur, wo sie Zeilen nachträglich ergänzt (`boots`, `sessions`, spaltenweise `runs`, `imports.status`) |
| `evaluator` | `SELECT` überall, Schreibrecht nur auf `clock_corrections` |
| `grafana_ro` | nur `SELECT` |

## 9. Repo-Struktur

```
├── docs/                    Architektur, ADRs, Diagramme
├── external/Thesis-Datenspec/  Submodul: Spec-Repo (Paket datenspec, JSON-Schemas, Beispiele; Vertrag Pico ↔ Pipeline)
├── src/pipeline/
│   ├── common/              Modelle, DB-Zugriff (db.py), Konfiguration (config/), Logging (log.py), Metriken
│   ├── migrate/             Migrationsskript (Bootstrap + SQL-Migrationen)
│   ├── ingest_mqtt/         MQTT-Ingestor
│   ├── sd_import/           SD-Importer
│   ├── processing/          Verarbeitung (processor): Parser/Validator, Mapping, Fachlogik
│   ├── evaluation/analyses/ einzelne, versionierte Auswertungen
│   └── control/             Laptop-CLI
├── db/raw/                  bootstrap.sql + migrations/ der Rohdaten-DB, wird ins Image kopiert
├── db/results/              bootstrap.sql + migrations/ der Ergebnis-DB, wird ins Image kopiert
├── infra/                   mosquitto, grafana, prometheus, chrony, docker
├── tools/                   dev.py: Befehle für Entwicklung und Betrieb (uv run tools/dev.py …)
├── simulator/               simulierte Picos für Entwicklung und Tests
├── benchmarks/              Messskripte, z. B. zum MQTT-Ingest (ADR 0006)
├── tests/                   unit, integration, fixtures
├── notebooks/               Exploration und Diagramme für die Thesis
└── data/                    lokale Daten, nicht im Git
```

## 10. Offene Punkte

- Offene Punkte des Ingests: siehe [ADR 0003](adr/0003-ingest-elt.md#offene-punkte)
- Offene Punkte des Loggings: siehe [ADR 0004](adr/0004-logging.md#offene-punkte)
- Offene Punkte der Metriken: siehe [ADR 0005](adr/0005-metriken.md#offene-punkte)
- MQTT-Ingest: [ADR 0006](adr/0006-mqtt-ingest.md), Umsetzung nach [Plan](plan-mqtt-ingest.md)
- Verarbeitung: [ADR 0009](adr/0009-processor.md#offene-punkte), Umsetzung nach [Plan](plan-processor.md)
- Zugriffsschutz des Brokers: siehe [ADR 0007](adr/0007-mqtt-zugriff.md#offene-punkte)
- Zeitserver: siehe [ADR 0010](adr/0010-zeitserver.md#offene-punkte)
- Datenbankschema der Ergebnis-DB ausarbeiten, inkl. Umrechnung der TCS3448-Rohcounts
- Rollen der Ergebnis-DB festlegen; bis dahin melden sich Dienste und Grafana dort als Superuser an
- Integrationstest für `pipeline.migrate`
- Konkrete Auswertungen und Fehlerrechnung definieren
- Entscheidung Pico-Firmware: eigenes Repo oder `firmware/` in diesem Repo
- Bedarf für ein RTC-Modul bei längerem Offline-Betrieb klären
