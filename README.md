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
`pipeline`) sind noch nicht implementiert und werden noch nicht gestartet.

| Dienst | Adresse |
|---|---|
| Grafana | <http://localhost:3000> (Zugang aus `.env`), Dashboards im Ordner „Thesis“ |
| Prometheus | <http://localhost:9090> |
| Rohdaten-DB | `localhost:5432` |
| Ergebnis-DB | `localhost:5433` |
| MQTT-Broker | `localhost:1883` |

### Alle Befehle

| Befehl | macht |
|---|---|
| `uv run tools/dev.py build` | Image bauen (braucht `GITHUB_TOKEN`) |
| `uv run tools/dev.py up` | Infrastruktur starten und warten, bis sie bereit ist |
| `uv run tools/dev.py migrate` | Migrationen der Rohdaten-DB anwenden |
| `uv run tools/dev.py down` | alles stoppen, Daten (Volumes) bleiben |
| `uv run tools/dev.py reset-raw-db` | Rohdaten-DB **mit allen Daten löschen**, neu anlegen und migrieren (mit Rückfrage) |
| `uv run tools/dev.py check` | Lint, Format, Typen und Unit-Tests |
| `uv run tools/dev.py backup` / `restore` | noch nicht umgesetzt |

Übersicht: `uv run tools/dev.py --help`.

### Logs

Die Dienste loggen JSON pro Zeile; lesen z. B. mit `jq` oder den Werkzeugen der IDE.
`migrate` gibt seine Zeilen direkt im Terminal aus. Dauerhaft laufende Dienste (sobald es
sie gibt, z. B. `processor`) liest man so:

```bash
docker compose logs -f --no-log-prefix processor
```

Konzept: [`docs/adr/0004-logging.md`](docs/adr/0004-logging.md), Metriken und Alarme:
[`docs/adr/0005-metriken.md`](docs/adr/0005-metriken.md), MQTT-Ingest:
[`docs/adr/0006-mqtt-ingest.md`](docs/adr/0006-mqtt-ingest.md).
