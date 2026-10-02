# Benchmarks MQTT-Ingest

Messungen zu [ADR 0003](../../docs/adr/0003-mqtt-ingest.md). Kein Produktivcode: Der
Prototyp schreibt nur `data`-Nachrichten und kennt weder Laufzeit-Logik (`run`, `info`,
Timeouts) noch Metriken.

| Datei | Inhalt |
|---|---|
| `payloads.py` | realistische `data`-Nachrichten (Schema v2, 4 TCS3448-Messungen, ~1,4 KB) |
| `rows.py` | Abbildung auf Zeilen von `raw_messages`, `measurements`, `tcs_captures` |
| `writers.py` | Schreibstrategien `naive`, `executemany`, `unnest`, `copy` |
| `bench_parse.py` | CPU pro Nachricht für JSON-Decoder und Pydantic-Validierung |
| `bench_db.py` | Schreibstrategien × Batchgröße gegen die echte Rohdaten-DB |
| `ingestor_proto.py` | Ingestor-Prototyp, Varianten `naive`, `batch`, `batch_ack` |
| `simulate.py` | simulierte Picos, je ein MQTT-Client, QoS 1 |
| `run_e2e.py` | Szenarien `steady` und `backlog`: Picos → Mosquitto → Ingestor → DB |
| `mosquitto/tuned.conf` | Broker-Konfiguration mit den Grenzen aus ADR 0003 |

## Ausführen

Die Benchmarks brauchen die Modelle aus `datenspec` ≥ v0.3.0 (Schema v2; das Projekt pinnt
noch v0.1.0) und zusätzlich `orjson`, `msgspec` und `psutil`. Sie laufen deshalb in einer
eigenen Umgebung neben dem Projekt:

```bash
# Rohdaten-DB mit Migrationen (wie in compose.yaml)
docker run -d --name tsdb -p 127.0.0.1:5432:5432 \
  -e POSTGRES_DB=rohdaten -e POSTGRES_USER=pipeline -e POSTGRES_PASSWORD=pw \
  -e TIMESCALEDB_TELEMETRY=off timescale/timescaledb:2.30.1-pg18
RAW_DB_NAME=rohdaten RAW_DB_USER=pipeline RAW_DB_PASSWORD=pw \
RAW_DB_MIGRATOR_PASSWORD=pw RAW_DB_INGESTOR_PASSWORD=pw \
RAW_DB_EVALUATOR_PASSWORD=pw RAW_DB_GRAFANA_RO_PASSWORD=pw \
  uv run python -m pipeline.migrate raw

cd benchmarks/mqtt_ingest
B="uv run --no-project --python 3.14 \
   --with 'datenspec @ git+https://github.com/EinHerzfuerSci-Fi/Thesis-Datenspec@v0.3.0' \
   --with paho-mqtt --with 'psycopg[binary]' --with orjson --with msgspec --with psutil \
   python"
DSN="--dsn postgresql://ingestor:pw@localhost/rohdaten \
     --admin-dsn postgresql://pipeline:pw@localhost/rohdaten"

$B bench_parse.py
$B bench_db.py $DSN --db-container tsdb
$B run_e2e.py steady --picos 3 --hz 10 --duration 60 $DSN
$B run_e2e.py steady --picos 3 --hz 10 --duration 60 --modes batch_ack \
   --broker-conf ../../infra/mosquitto/mosquitto.conf $DSN
$B run_e2e.py backlog --picos 3 --hz 10 --duration 60 --modes batch_ack \
   --broker-conf ../../infra/mosquitto/mosquitto.conf $DSN
```

`run_e2e.py` startet den Broker für jede Variante neu im Container `bench-mqtt` (Port
1883) und leert vorher die Tabellen. Die CPU-Zeit von DB und Broker kommt aus der cgroup
des jeweiligen Containers, die des Ingestors aus `/proc`. Gemessen unter Linux mit
cgroup v1 oder v2.

**Achtung:** `bench_db.py` und `run_e2e.py` leeren `raw_messages`, `measurements`,
`tcs_captures`, `runs`, `boots` und `devices`. Nur gegen eine Wegwerf-DB ausführen.
