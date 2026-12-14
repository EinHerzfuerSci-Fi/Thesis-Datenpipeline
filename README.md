# Thesis-Datenpipeline

## Umfang
Inkludiert die folgenden Bereiche:
- Datenannahme der Sensoren über Netzwerk
- Datenannahme der Sensoren über SD Karte
- Speichern der Sensoren Daten in Datenbank
- Telemetrie mittels Grafana
- Aufrechterhalten des MQTT Netzwerkes.
- Anfängliches Verarbeiten der Sensordaten
- Anfängliches Vergleichen der SD und Netzwerkdaten
- Anfängliche Fehlerberechnung
- Anfängliche Visualisierung der Messdaten, ggf. mit Grafana


## Einrichtung und Bedienung

Die Befehle laufen gleich unter macOS, Linux und Windows (nativ in PowerShell, ohne WSL).
Wo sich die Shells unterscheiden, stehen beide Varianten da. Details zur Architektur:
[`docs/architecture.md`](docs/architecture.md).

### Voraussetzungen

- [Docker](https://docs.docker.com/get-docker/) mit Compose v2 (Docker Desktop, unter macOS
  auch OrbStack)
- [uv](https://docs.astral.sh/uv/); Python 3.14 holt uv bei Bedarf selbst
- git
- Das Spec-Repo [`EinHerzfuerSci-Fi/Thesis-Datenspec`](https://github.com/EinHerzfuerSci-Fi/Thesis-Datenspec)
  (Paket `datenspec`) ist öffentlich und als Submodul unter `external/Thesis-Datenspec`
  eingebunden; Zugangsdaten sind nicht nötig.

### Einmalig

1. Submodul holen (entfällt bei `git clone --recurse-submodules`):

   ```bash
   git submodule update --init
   ```

   Abhängigkeiten installieren (legt `.venv` an; `datenspec` kommt aus dem Submodul):

   ```bash
   uv sync
   ```

2. `.env` aus der Vorlage anlegen und alle Passwörter setzen, **mindestens 6 Zeichen**:

   ```bash
   cp .env.example .env
   ```

   ```powershell
   Copy-Item .env.example .env
   ```

   Die Passwörter der Superuser (`RAW_DB_PASSWORD`, `RESULTS_DB_PASSWORD`) übernimmt
   PostgreSQL nur beim ersten Anlegen des Volumes; später geändert wirken sie erst nach
   einem neuen Volume. Die Passwörter der Rollen setzt `migrate` bei jedem Lauf.

   Der Broker verlangt standardmäßig eine Anmeldung (`MQTT_AUTH=on`,
   [ADR 0007](docs/adr/0007-mqtt-zugriff.md)): `MQTT_INGESTOR_PASSWORD`,
   `MQTT_LAPTOP_PASSWORD`, `MQTT_CMD_BRIDGE_PASSWORD`, `MQTT_HEALTHCHECK_PASSWORD` und je Pico
   `MQTT_PICO_<device_id>` setzen. `up` macht daraus `data/mqtt/passwd`.

### Image bauen

`datenspec` wird aus dem Submodul ins Image gebaut; fehlt es, holt `build` es vorher selbst.

```bash
uv run tools/dev.py build
```

Der Git-Stand kommt als Version ins Image (`0.1.0+a1e1dc3`, mit `-dirty` bei nicht
committeten Änderungen). Für ein eindeutig zuordenbares Image vorher committen.

### Starten

```bash
uv run tools/dev.py up
```

`up` startet Datenbanken, Broker, Zeitserver, Grafana und Prometheus, wendet die
Migrationen an (Service `migrate`) und startet dann die Pipeline-Dienste Ingestor,
SD-Importer, processor und Befehls-Bridge (Profil `pipeline`). Es wartet, bis jeder Dienst gesund ist:
Bei den Pipeline-Diensten heißt das, der Metrik-Endpunkt antwortet; ob DB und Broker
erreichbar sind, zeigen die Alarme in Grafana. `uv run tools/dev.py up --infra` startet
nur die Infrastruktur, um einen Dienst aus der Entwicklungsumgebung dagegen laufen zu
lassen (siehe unten).

Stoppen immer mit `uv run tools/dev.py down`. `.env` setzt `COMPOSE_PROFILES=pipeline`,
damit auch ein direktes `docker compose down` alle Container sieht: Ohne das Profil
entfernt es das Netz unter den laufenden Pipeline-Containern, die danach mit „network not
found“ nicht mehr starten.

| Dienst | Adresse |
|---|---|
| Grafana | <http://localhost:3000> (Zugang aus `.env`), Dashboards im Ordner „Thesis“ |
| Prometheus | <http://localhost:9090> |
| Rohdaten-DB | `localhost:5432` |
| Ergebnis-DB | `localhost:5433` |
| MQTT-Broker | `localhost:1883` |
| Zeitserver (NTP) | UDP `123`, für die Picos über die IP des Hosts im Messnetz |

### Snapshot der Rohdaten-DB (Reproduzierbarkeit)

Damit sich die Auswertungen (z. B. die Notebooks unter `notebooks/`) mit genau den Daten
nachvollziehen lassen, auf denen sie beruhen, liegt der Stand der Rohdaten-DB im Repo:

| Datei | Inhalt |
|---|---|
| `db/raw/snapshot/db-raw.dump` | `pg_dump -Fc` (komprimiert) der ganzen Rohdaten-DB: `raw_messages`, alle daraus abgeleiteten Tabellen (Messwerte, Läufe, Boots, …), Notizen, Tags und `schema_migrations` |
| `db/raw/snapshot/snapshot.json` | Zeitpunkt, Git-Stand, Image samt PostgreSQL- und TimescaleDB-Version, letzte Migration, Zahl der Hypertables und Zeilen je Tabelle |

Es gibt immer nur **einen** Snapshot; ältere Stände stehen in der Git-Historie. Wer einen
bestimmten Commit auscheckt, bekommt also den Datenstand, mit dem dort gearbeitet wurde.
Die Ergebnis-DB ist nicht enthalten: Der evaluator rechnet sie aus der Rohdaten-DB neu.

**Datenbank aus dem Snapshot aufsetzen** (frischer Klon oder bestehende Installation):

```bash
uv run tools/dev.py build
uv run tools/dev.py reset-raw-db --from-snapshot
uv run tools/dev.py up
```

`reset-raw-db --from-snapshot` **löscht eine vorhandene Rohdaten-DB samt Volume** (mit
Rückfrage, `--yes` ohne), startet `db-raw` leer und spielt den Snapshot ein: erst die
Rollen aus `db/raw/bootstrap.sql`, dann `pg_restore` zwischen
`timescaledb_pre_restore()` und `timescaledb_post_restore()`. Danach vergleicht es die
Zeilen je Tabelle und die Hypertables mit `snapshot.json` und bricht bei jeder Abweichung
mit Exit 1 ab. Zum Schluss setzt `migrate` die Passwörter der Rollen aus `.env` und
wendet Migrationen an, die neuer sind als der Snapshot. Bis dahin kann sich kein Dienst
anmelden, also schreibt auch keiner in die halb eingespielte DB.

Voraussetzung ist dasselbe Image wie beim Erstellen (`image` in `snapshot.json`):
`pg_restore` einer TimescaleDB-Datenbank verlangt die gleiche Version der Extension.
`compose.yaml` legt die Version fest; wer sie anhebt, sollte danach einen neuen Snapshot
erstellen.

**Snapshot aktualisieren**, bei laufender DB:

```bash
uv run tools/dev.py snapshot-raw
git add db/raw/snapshot
git commit -m "data: Snapshot der Rohdaten-DB"
```

`snapshot-raw` überschreibt beide Dateien. Zur Probe spielt es den Dump vorher in einen
Wegwerf-Container ein; die Zahlen in `snapshot.json` stammen aus dieser Probe und nicht
aus der laufenden DB, in die Ingestor und processor weiter schreiben. Schlägt die Probe
fehl, bleibt der bisherige Snapshot liegen. Für einen sauberen Git-Stand in
`snapshot.json` (ohne `-dirty`) vorher den Code committen.

### MQTT-Ingestor

Speichert jede Nachricht unter `thesis/#` unverändert in `raw_messages` und bestätigt sie
dem Broker erst nach dem Commit ([ADR 0006](docs/adr/0006-mqtt-ingest.md)). Läuft im
Container nach `up`; einzeln neu starten:

```bash
docker compose up -d ingestor
```

Oder lokal aus der Entwicklungsumgebung, gegen die Container aus `up --infra`. `.env` enthält als
`RAW_DB_USER` den Superuser; der Ingestor soll sich aber mit seinen eigenen Rollen bei DB
und Broker anmelden:

```bash
env RAW_DB_USER=ingestor RAW_DB_PASSWORD="$(grep '^RAW_DB_INGESTOR_PASSWORD=' .env | cut -d= -f2-)" \
  MQTT_USERNAME=ingestor MQTT_PASSWORD="$(grep '^MQTT_INGESTOR_PASSWORD=' .env | cut -d= -f2-)" \
  uv run python -m pipeline.ingest_mqtt
```

```powershell
$env:RAW_DB_USER = "ingestor"
$env:RAW_DB_PASSWORD = ((Get-Content .env | Select-String '^RAW_DB_INGESTOR_PASSWORD=') -split '=', 2)[1]
$env:MQTT_USERNAME = "ingestor"
$env:MQTT_PASSWORD = ((Get-Content .env | Select-String '^MQTT_INGESTOR_PASSWORD=') -split '=', 2)[1]
uv run python -m pipeline.ingest_mqtt
```

Es darf nur **ein** Ingestor laufen: Startet ein zweiter, übernimmt er die Session beim
Broker, und der erste beendet sich mit CRITICAL „Session von anderer Instanz übernommen“.
Strg+C bzw. `docker compose stop ingestor` beendet ihn geordnet.

Der Broker speichert Sessions und Warteschlangen je nach `MQTT_PERSISTENCE` in `.env`:
`sqlite` (Standard, übersteht Abstürze), `snapshot` oder `none`. Nach einer Änderung
`uv run tools/dev.py up` erneut ausführen; ein Wechsel übernimmt keine alten Sessions.

### Verarbeitung (processor)

Liest `raw_messages` und schreibt daraus die Daten- und Metatabellen samt Stand-Zeile je
Nachricht in `raw_processing` ([ADR 0009](docs/adr/0009-processor.md)). Läuft im Container
nach `up`; einzeln neu starten:

```bash
docker compose up -d processor
```

Oder lokal, mit der eigenen Rolle `processor`:

```bash
env RAW_DB_USER=processor RAW_DB_PASSWORD="$(grep '^RAW_DB_PROCESSOR_PASSWORD=' .env | cut -d= -f2-)" \
  uv run python -m pipeline.processing
```

```powershell
$env:RAW_DB_USER = "processor"
$env:RAW_DB_PASSWORD = ((Get-Content .env | Select-String '^RAW_DB_PROCESSOR_PASSWORD=') -split '=', 2)[1]
uv run python -m pipeline.processing
```

Es läuft immer nur **ein** processor; ein zweiter wartet mit der Warnung „Sperre belegt“,
bis der erste aufhört. Was mit einzelnen Nachrichten geschah, steht in `raw_processing`
(`result`, `error_stage`, `error_code`), nicht im Log.

**Neuaufbau** nach einer Korrektur am Code: `uv run tools/dev.py rebuild-raw` stoppt den
processor, leert alle seine Tabellen (die Originale in `raw_messages` bleiben) und startet
ihn wieder. Bis er fertig ist (Log „Neuaufbau verarbeitet“), zeigt Grafana keine neuen
Daten; die Verzugs-Alarme schweigen so lange.

### SD-Importer

Bringt JSONL-Dateien von der SD-Karte eines Pico unverändert in die Rohdaten-DB
([ADR 0012](docs/adr/0012-sd-importer.md)). Zwei Wege, derselbe Kern:

- **Inbox:** Der Dienst `sd-importer` (läuft nach `up`) überwacht `data/sd_inbox/`.
  Dateien oder ganze Ordner dorthin kopieren; genommen wird rekursiv jede `*.jsonl`
  (keine versteckten Dateien, kein `*.part`), sobald sie 10 s lang unverändert ist.
  Nach dem Import ist die Datei aus der Inbox gelöscht, das Original liegt
  schreibgeschützt unter `data/archive/<Datum>/<Hash-Präfix>_<Name>`. Eine schon
  importierte Datei (gleicher Hash) wandert nach `data/sd_inbox/known/`; den Ordner von
  Hand leeren. Andere Dateien bleiben liegen (WARNING im Log).
- **Direkt:** Dateien oder Ordner (z. B. die eingesteckte Karte) importieren, ohne sie zu
  kopieren; die Pfade werden nur lesend in den Container eingebunden, die Karte bleibt
  unverändert:

  ```bash
  uv run tools/dev.py sd-import /Volumes/PICO
  ```

  Eine Zeile je Datei (`landed`, `known`, `failed`, `error`), Exit 1, wenn eine Datei
  nicht `landed` oder `known` ist.

Den Abschluss (`imports.status` `complete`/`incomplete`) setzt der processor, sobald alle
Zeilen der Datei verarbeitet sind. Metriken und Panels: Dashboard „Pipeline-Gesundheit“,
Abschnitt „SD-Import“. Testdateien erzeugt der Simulator, nur in temporäre Ordner:
`uv run picosim run sd_power_loss --offline --sd-dir /tmp/sd`.

### Abgleich MQTT ↔ SD (evaluator)

Der Dienst `evaluator` vergleicht alle 4 Stunden (und direkt nach dem Start) jeden Boot,
zu dem ein abgeschlossener SD-Import dazugekommen ist, mit seinen MQTT-Kopien
([ADR 0013](docs/adr/0013-abgleich-mqtt-sd.md)). Ob ein Datensatz auf der Karte sein
müsste, folgt aus `telemetry.sd_state` (Karte gesteckt → erwartet, Wechsel → unsicher,
Karte fehlt → kein Befund); für Messreihen mit Ende zusätzlich aus `n_data`
(„auf keinem Weg“). Die Zahlen stehen in der Ergebnis-DB (`source_comparisons`,
`source_comparison_tables`), die betroffenen Datensätze als Parquet unter
`data/exports/abgleich/<device_id>/boot_<boot_id>/`. Dashboard „Abgleich MQTT ↔ SD“.

Sofort statt im nächsten Takt:

```bash
uv run tools/dev.py evaluate
```

### Broker: Anmeldung und neue Picos

Ein neuer Pico braucht einen Benutzer am Broker:

1. In `.env` eine Zeile `MQTT_PICO_<device_id>=<passwort>` (mindestens 6 Zeichen).
2. `uv run tools/dev.py mqtt-users` (erzeugt `data/mqtt/passwd`, startet den Broker neu).
3. Dasselbe Passwort mit Benutzername = `device_id` in die Firmware des Picos.

Mitlesen mit dem Benutzer `laptop`:

```bash
mosquitto_sub -h localhost -u laptop -P '<MQTT_LAPTOP_PASSWORD>' -t 'thesis/#' -v
```

Der Simulator (`picosim`) meldet sich ohne Zugangsdaten an. Für Läufe gegen den lokalen
Stack `MQTT_AUTH=off` in `.env` setzen und `uv run tools/dev.py up`; Broker und Ingestor
warnen dann im Log, dass jedes Gerät im Netz alles darf.

### Zeitserver für die Picos

Der Dienst `chrony` beantwortet NTP-Anfragen auf UDP 123 ([ADR 0010](docs/adr/0010-zeitserver.md)).
In die Firmware gehört die IP des Hosts im Messnetz (MicroPython kennt kein `.local`); der
Host braucht dort also eine feste Adresse.

- **Quellen:** `NTP_UPSTREAM` in `.env`, Standard die Server der PTB; `off` ohne
  Internet. Ohne erreichbare Quelle antwortet er mit der Uhr des Hosts als Stratum 10,
  ebenso rund eine Minute nach jedem Start.
- **Zustand:** `docker compose exec chrony chronyc tracking` (Stratum 2–3 = mit dem
  Internet abgeglichen, 10 = Uhr des Hosts; „System time“ = Abweichung der Docker-VM)
  und `chronyc sources`.
- Nach einer Änderung an `infra/chrony/Dockerfile`: `docker compose build chrony`.

**Während Messungen darf der Host nicht schlafen.** Im Ruhezustand steht die Uhr der
Docker-VM; danach lieferte der Zeitserver im Test kurz eine um 26 s falsche Zeit als
gültig aus. Unter macOS am Netzteil z. B. für die Dauer der Messung in einem Terminal:

```bash
caffeinate -is
```

Zugeklappt schläft ein MacBook ohne externen Bildschirm trotzdem.

### Alle Befehle

| Befehl | macht |
|---|---|
| `uv run tools/dev.py build` | Image bauen (mit `datenspec` aus dem Submodul) |
| `uv run tools/dev.py up` | Passwortdatei des Brokers erzeugen, Stack samt Migration und Pipeline-Diensten starten und warten, bis alles gesund ist; `--infra` nur die Infrastruktur |
| `uv run tools/dev.py mqtt-users` | Benutzer des Brokers aus `.env` übernehmen, Broker neu starten |
| `uv run tools/dev.py migrate` | Migrationen der Rohdaten- und der Ergebnis-DB erneut anwenden (`up` tut das schon) |
| `uv run tools/dev.py evaluate` | einen Durchlauf des Abgleichs MQTT ↔ SD sofort ausführen |
| `uv run tools/dev.py down` | alles stoppen, Daten (Volumes) bleiben |
| `uv run tools/dev.py reset-raw-db` | Rohdaten-DB **mit allen Daten löschen**, neu anlegen und migrieren (mit Rückfrage); `--from-snapshot` spielt dabei den Snapshot aus dem Repo ein |
| `uv run tools/dev.py snapshot-raw` | aktuellen Stand der Rohdaten-DB als Snapshot nach `db/raw/snapshot/` schreiben (danach committen) |
| `uv run tools/dev.py rebuild-raw` | Tabellen des processor leeren und aus `raw_messages` neu aufbauen (mit Rückfrage) |
| `uv run tools/dev.py sd-import <pfad>…` | SD-Dateien oder Ordner direkt importieren (nur lesend eingebunden), eine Zeile je Datei |
| `uv run tools/dev.py check` | Lint, Format, Typen und Unit-Tests |
| `uv run tools/dev.py backup` | beide DBs in den Dump-Ordner sichern ([ADR 0008](docs/adr/0008-backup.md)) |
| `uv run tools/dev.py restore-test` | neueste Dumps zur Probe in Wegwerf-Container einspielen und mit live vergleichen |
| `uv run tools/dev.py restore` | noch nicht umgesetzt |

Übersicht: `uv run tools/dev.py --help`.

### Logs

Die Dienste loggen JSON pro Zeile; lesen z. B. mit `jq` oder den Werkzeugen der IDE.
`migrate` gibt seine Zeilen direkt im Terminal aus. Dauerhaft laufende Dienste liest man so:

```bash
docker compose logs -f --no-log-prefix ingestor
```

Konzept: [`docs/adr/0004-logging.md`](docs/adr/0004-logging.md), Metriken und Alarme:
[`docs/adr/0005-metriken.md`](docs/adr/0005-metriken.md), MQTT-Ingest:
[`docs/adr/0006-mqtt-ingest.md`](docs/adr/0006-mqtt-ingest.md), Zugriffsschutz des Brokers:
[`docs/adr/0007-mqtt-zugriff.md`](docs/adr/0007-mqtt-zugriff.md), Zeitserver:
[`docs/adr/0010-zeitserver.md`](docs/adr/0010-zeitserver.md).

## Abhängigkeiten

Die direkten Abhängigkeiten (Laufzeit sowie die Gruppen `dev` und `notebooks`) mit den
installierten Versionen und ihren Lizenzen stehen in [DEPENDENCIES.md](DEPENDENCIES.md).
Die Datei wird erzeugt mit:

```bash
uv run python tools/abhaengigkeiten.py
```
