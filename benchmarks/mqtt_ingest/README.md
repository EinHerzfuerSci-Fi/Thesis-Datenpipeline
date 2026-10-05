# Benchmarks MQTT-Ingest

Messungen zu [ADR 0006](../../docs/adr/0006-mqtt-ingest.md). Kein Produktivcode: Der
Prototyp schreibt nur `data`-Nachrichten und kennt weder Laufzeit-Logik (`run`, `info`,
Timeouts) noch Metriken.

**Stand 2026-10-05:** Der Prototyp folgt dem früheren Ansatz (ETL, schreibt auch
`measurements` und `tcs_captures`) und läuft gegen die aktuellen Migrationen nicht mehr
(`created_at` ohne Default, Rolle `ingestor` darf nur anlanden). Seine Messungen (M1–M4)
bleiben als Grundlage stehen. Nachgemessen wird der echte Dienst mit
`run_e2e.py --modes service` (M5).

| Datei | Inhalt |
|---|---|
| `payloads.py` | realistische `data`-Nachrichten (Schema v2, 4 TCS3448-Messungen, ~1,4 KB) |
| `rows.py` | Abbildung auf Zeilen von `raw_messages`, `measurements`, `tcs_captures` |
| `writers.py` | Schreibstrategien `naive`, `executemany`, `unnest`, `copy` |
| `bench_parse.py` | CPU pro Nachricht für JSON-Decoder und Pydantic-Validierung |
| `bench_db.py` | Schreibstrategien × Batchgröße gegen die echte Rohdaten-DB |
| `ingestor_proto.py` | Ingestor-Prototyp, Varianten `naive`, `batch`, `batch_ack` |
| `run_e2e.py --modes service` | startet statt des Prototyps `python -m pipeline.ingest_mqtt` aus `.venv` des Projekts (vorher `uv sync` im Wurzelverzeichnis) |
| `simulate.py` | simulierte Picos, je ein MQTT-Client, QoS 1 |
| `run_e2e.py` | Szenarien `steady` und `backlog`: Picos → Mosquitto → Ingestor → DB |
| `mosquitto/tuned.conf` | Broker-Konfiguration mit den Grenzen aus ADR 0003 |

## Lokal ausführen

### Voraussetzungen

- **Docker** (Linux nativ oder Docker Desktop unter macOS; unter Windows aus WSL 2)
- **uv**; es holt Python 3.14 bei Bedarf selbst (`uv python install 3.14`). Ein
  Release-Candidate von 3.14 reicht nicht, Pydantic 2.13 braucht die finale Version.
- **Lesezugriff auf `Thesis-Datenspec`** über die normalen Git-Zugangsdaten: Die Benchmarks
  brauchen `datenspec` v0.3.0 (Schema v2) und zusätzlich `orjson`, `msgspec`, `psutil`.
  Deshalb laufen sie in einer eigenen Umgebung neben dem Projekt (`uv run --no-project`).

Die Messung belegt die Ports **5434** (DB) und **1884** (Broker), damit sie neben dem
Stack aus `compose.yaml` (5432, 1883) laufen kann. Sie startet eigene Container `tsdb`
und `bench-mqtt` und rührt die Compose-Volumes nicht an.

**Achtung:** `bench_db.py` und `run_e2e.py` leeren `raw_messages`, `measurements`,
`tcs_captures`, `runs`, `boots` und `devices`. Nur gegen die Wegwerf-DB `tsdb` richten,
nie gegen `db-raw`.

### 1. Wegwerf-DB mit den Migrationen des Repos

Im Wurzelverzeichnis des Repos:

```bash
docker run -d --name tsdb -p 127.0.0.1:5434:5432 \
  -e POSTGRES_DB=rohdaten -e POSTGRES_USER=pipeline -e POSTGRES_PASSWORD=pw \
  -e TIMESCALEDB_TELEMETRY=off timescale/timescaledb:2.30.1-pg18
until docker exec tsdb pg_isready -q -U pipeline -d rohdaten; do sleep 1; done

RAW_DB_PORT=5434 RAW_DB_NAME=rohdaten RAW_DB_USER=pipeline RAW_DB_PASSWORD=pw \
RAW_DB_MIGRATOR_PASSWORD=pw RAW_DB_INGESTOR_PASSWORD=pw \
RAW_DB_EVALUATOR_PASSWORD=pw RAW_DB_GRAFANA_RO_PASSWORD=pw \
  uv run python -m pipeline.migrate raw
```

Die Umgebungsvariablen haben Vorrang vor `.env`; die Passwörter gelten nur für diesen
Container.

### 2. Umgebung für die Benchmarks

Funktioniert in bash und zsh:

```bash
cd benchmarks/mqtt_ingest
bench() {
  uv run --no-project --python 3.14 \
    --with "datenspec @ git+https://github.com/EinHerzfuerSci-Fi/Thesis-Datenspec@v0.3.0" \
    --with paho-mqtt --with "psycopg[binary]" --with orjson --with msgspec --with psutil \
    python "$@"
}
DSN=(--dsn postgresql://ingestor:pw@localhost:5434/rohdaten
     --admin-dsn postgresql://pipeline:pw@localhost:5434/rohdaten)
E2E=(--mqtt-port 1884 "${DSN[@]}")
```

Der erste Aufruf von `bench` baut die Umgebung (einige Sekunden), danach kommt sie aus dem
Cache von uv.

### 3. Messungen

| Befehl | misst | Dauer |
|---|---|---|
| `bench bench_parse.py` | M1: Parsen, ohne Docker | ~10 s |
| `bench bench_db.py "${DSN[@]}"` | M2: Schreibstrategien | ~3 min |
| `bench run_e2e.py steady --picos 3 --hz 10 --duration 60 "${E2E[@]}"` | M3: naiv, Batch, Batch + Ack bei 30 Nachr./s | ~4 min |
| `bench run_e2e.py steady --picos 3 --hz 1 --duration 60 --modes naive batch_ack "${E2E[@]}"` | M3: erwartete Last | ~3 min |
| `bench run_e2e.py steady --picos 30 --hz 10 --duration 30 --modes naive batch_ack "${E2E[@]}"` | M3: Stresstest | ~2 min |
| `bench run_e2e.py backlog --picos 30 --hz 10 --duration 60 --modes naive batch_ack "${E2E[@]}"` | M3: Rückstau abbauen | ~4 min |
| `bench run_e2e.py steady --picos 3 --hz 10 --duration 60 --modes service --broker-conf ../../infra/mosquitto/mosquitto.conf "${E2E[@]}"` | M5: echter Dienst bei 30 Nachr./s (ebenso `--hz 1`, `--picos 30`, `backlog`) | ~1,5 min |
| `bench run_e2e.py backlog --picos 3 --hz 10 --duration 60 --modes batch_ack --broker-conf ../../infra/mosquitto/mosquitto.conf "${E2E[@]}"` | M4: Verlust mit Repo-Konfiguration | ~1,5 min |
| `bench run_e2e.py steady --picos 3 --hz 10 --duration 60 --modes batch_ack --protocol v311 --broker-conf ../../infra/mosquitto/mosquitto.conf "${E2E[@]}"` | M4: Inflight-Grenze bei MQTT 3.1.1 | ~1,5 min |

Zum Ausprobieren reicht `--duration 5`. `bench_db.py --n 600` ist ebenfalls schnell, lässt
dann aber die Batchgröße 1000 aus. `run_e2e.py` gibt pro Variante eine JSON-Zeile aus;
`--receive-maximum`, `--max-delay` und `--writer` ändern die Parameter des Ingestors.

`run_e2e.py` startet den Broker für jede Variante neu im Container `bench-mqtt` und leert
vorher die Tabellen. Die CPU-Zeit von DB und Broker kommt aus der cgroup des jeweiligen
Containers: vom Host aus, wenn er sie sieht (Linux, cgroup v1 und v2), sonst per
`docker exec` aus dem Container selbst (Docker Desktop). Die des Ingestors kommt aus dem
Prozess selbst. Unter Docker Desktop läuft die DB in einer VM, der Ingestor nativ; die
absoluten Werte sind dann nicht mit den Linux-Messungen in ADR 0003 vergleichbar, die
Verhältnisse zwischen den Varianten schon.

Für belastbare Zahlen andere Last auf dem Rechner vermeiden und jede Messung zwei- bis
dreimal laufen lassen.

### Aufräumen

```bash
docker rm -f tsdb bench-mqtt
```
