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
- Zugriff auf das private Repo `EinHerzfuerSci-Fi/Thesis-Datenspec` (Paket `datenspec`):
  - für `uv sync` über die normalen git-Zugangsdaten (Schlüsselbund, Git Credential
    Manager o. ä.),
  - für das Image als `GITHUB_TOKEN` (siehe unten); bei einem fine-grained Token reicht
    „Contents: Read-only“ für dieses Repo.

### Einmalig

1. Abhängigkeiten installieren (legt `.venv` an):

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
   `MQTT_LAPTOP_PASSWORD`, `MQTT_HEALTHCHECK_PASSWORD` und je Pico
   `MQTT_PICO_<device_id>` setzen. `up` macht daraus `data/mqtt/passwd`.

### Image bauen

Den Token nur für die Sitzung setzen, verdeckt eingeben, nicht in Dateien speichern:

```bash
read -rs GITHUB_TOKEN && export GITHUB_TOKEN
```

```powershell
$env:GITHUB_TOKEN = Read-Host -MaskInput
```

`-MaskInput` gibt es ab PowerShell 7. In Windows PowerShell 5.1:

```powershell
$env:GITHUB_TOKEN = [Net.NetworkCredential]::new("", (Read-Host -AsSecureString)).Password
```

Dann in **derselben** Sitzung bauen:

```bash
uv run tools/dev.py build
```

Der Git-Stand kommt als Version ins Image (`0.1.0+a1e1dc3`, mit `-dirty` bei nicht
committeten Änderungen). Für ein eindeutig zuordenbares Image vorher committen.

### Starten

```bash
uv run tools/dev.py up
```

```bash
uv run tools/dev.py migrate
```

`up` startet Datenbanken, Broker, Grafana und Prometheus. Die Pipeline-Dienste (Profil
`pipeline`) startet `up` nicht; umgesetzt ist bisher der MQTT-Ingestor (siehe unten).

| Dienst | Adresse |
|---|---|
| Grafana | <http://localhost:3000> (Zugang aus `.env`), Dashboards im Ordner „Thesis“ |
| Prometheus | <http://localhost:9090> |
| Rohdaten-DB | `localhost:5432` |
| Ergebnis-DB | `localhost:5433` |
| MQTT-Broker | `localhost:1883` |

### MQTT-Ingestor

Speichert jede Nachricht unter `thesis/#` unverändert in `raw_messages` und bestätigt sie
dem Broker erst nach dem Commit ([ADR 0006](docs/adr/0006-mqtt-ingest.md)). Im Container
(nach `build`, `up` und `migrate`):

```bash
docker compose --profile pipeline up -d ingestor
```

Oder lokal aus der Entwicklungsumgebung, gegen die Container aus `up`. `.env` enthält als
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
Nachricht in `raw_processing` ([ADR 0009](docs/adr/0009-processor.md)). Im Container:

```bash
docker compose --profile pipeline up -d processor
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

### Alle Befehle

| Befehl | macht |
|---|---|
| `uv run tools/dev.py build` | Image bauen (braucht `GITHUB_TOKEN`) |
| `uv run tools/dev.py up` | Passwortdatei des Brokers erzeugen, Infrastruktur starten und warten, bis sie bereit ist |
| `uv run tools/dev.py mqtt-users` | Benutzer des Brokers aus `.env` übernehmen, Broker neu starten |
| `uv run tools/dev.py migrate` | Migrationen der Rohdaten-DB anwenden |
| `uv run tools/dev.py down` | alles stoppen, Daten (Volumes) bleiben |
| `uv run tools/dev.py reset-raw-db` | Rohdaten-DB **mit allen Daten löschen**, neu anlegen und migrieren (mit Rückfrage) |
| `uv run tools/dev.py rebuild-raw` | Tabellen des processor leeren und aus `raw_messages` neu aufbauen (mit Rückfrage) |
| `uv run tools/dev.py check` | Lint, Format, Typen und Unit-Tests |
| `uv run tools/dev.py backup` / `restore` | noch nicht umgesetzt |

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
[`docs/adr/0007-mqtt-zugriff.md`](docs/adr/0007-mqtt-zugriff.md).
