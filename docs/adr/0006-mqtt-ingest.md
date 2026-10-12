# ADR 0006: MQTT-Ingest schnell und ressourcenschonend

Stand: 2026-10-05
Status: angenommen und umgesetzt (2026-10-05)

Grundlage sind [`docs/architecture.md`](../architecture.md) §4.1 und §4.4, [ADR 0001](0001-rohdaten-db.md), [ADR 0002](0002-rohdaten-db-spalten.md), [ADR 0003](0003-ingest-elt.md) (Ingest als ELT), [ADR 0004](0004-logging.md) (Logging, `ingest_events`) und [ADR 0005](0005-metriken.md) (Metriken). Dieses Dokument untersucht, wie der MQTT-Ingestor (`src/pipeline/ingest_mqtt/`) Nachrichten schnell und mit wenig CPU, Arbeitsspeicher und Schreiblast in die Rohdaten-DB bringt, ohne die Zusagen der Architektur (keine stillen Verluste, Rohdaten unverändert) aufzuweichen. Die Optionen sind, soweit möglich, gemessen; Skripte und Anleitung liegen in [`benchmarks/mqtt_ingest/`](../../benchmarks/mqtt_ingest/). Der Plan für die Umsetzung steht in [`docs/plan-mqtt-ingest.md`](../plan-mqtt-ingest.md).

Das Dokument hieß zuerst ADR 0003 und entstand parallel zu [ADR 0003](0003-ingest-elt.md). Die Messungen stammen von einem Prototyp, der noch nach dem früheren Ansatz (ETL) auch `measurements` und `tcs_captures` schrieb, validierte und Platzhalter anlegte. Nach ADR 0003 landet der Ingestor nur die Originale in `raw_messages` an; Parsen, Abbilden und Platzhalter gehören zum `processor`. Was davon betroffen ist, ist bei den einzelnen Punkten vermerkt.

## Überblick

| Bereich | Entscheidung |
|---|---|
| Umsetzung | eigener Python-Dienst mit paho-mqtt und psycopg 3, kein fertiges Ingest-Werkzeug (I1) |
| Nebenläufigkeit | paho-Netzwerkthread nimmt nur entgegen, ein Writer-Thread dekodiert, schreibt und bestätigt (I2) |
| Bestätigung | MQTT v5, `manual_ack`: PUBACK erst nach dem Commit, nur für Nachrichten der aktuellen Verbindung (I3) |
| Batching | Micro-Batches: spätestens nach 1 s oder 1000 Nachrichten, eine Transaktion pro Batch (I4) |
| SQL | `COPY` direkt nach `raw_messages` (I5) |
| Commit | `synchronous_commit` bleibt `on` (I6) |
| Validierung | keine im Ingestor; die Messung gilt für den `processor` (I7) |
| Platzhalter | keine im Ingestor; die Messung gilt für den `processor` (I8) |
| Broker | Warteschlange 512 MiB pro Client, Persistenz wählbar (`MQTT_PERSISTENCE`, Standard SQLite-Plugin), alte Sessions nach 7 Tagen verwerfen (I9) |

Gemessener Effekt bei 3 Picos × 10 Hz (30 `data`-Nachrichten/s) gegenüber dem naiven Ansatz (eine Transaktion pro Nachricht im Callback), noch mit dem ETL-Prototyp: CPU von Ingestor und DB zusammen **etwa 19 % → 4 % eines Kerns**, Abbau eines Rückstaus von 18.000 Nachrichten **~140 → ~1.800 Nachrichten/s**. Der Preis ist eine Latenz bis zur DB von ~0,5 s (Median) statt ~8 ms. Ein Ingestor, der nur `raw_messages` schreibt, braucht weniger; die Werte sind eine obere Schranke. Die Kosten der Datentabellen fallen im `processor` an.

## Kontext

### Was der Ingestor leisten muss

Aus architecture.md §4.1/§4.4, ADR 0003 und ADR 0004:

- **jede** empfangene Nachricht unverändert in `raw_messages`, mit `topic`, `ts_received`, DUP- und RETAIN-Flag, auch Duplikate, retained Zustellungen und unlesbare Nachrichten
- ungültige Bytes ersetzen bzw. entfernen und in `decode_note` vermerken, weil `payload` `text` ist (gemeinsam mit dem SD-Importer)
- **nicht** parsen, validieren oder Datentabellen schreiben; das macht der `processor`
- eigene Ereignisse in `ingest_events` (`start`, `stop`, `connected` mit `session_present`, `disconnected`)
- keine Nachricht bestätigen, die nicht in der DB steht
- Metriken für Prometheus (ADR 0005, B2), Logging nach ADR 0004

### Last

| Fall | Picos × Rate | `data`/s | Quelle |
|---|---|---|---|
| erwartet | 3 × 0,25–1 Hz | 0,75–3 | ADR 0001, D1 |
| Obergrenze | 3 × 10 Hz | 30 | architecture.md, Randbedingungen |
| Reserve (Stresstest) | 30 × 10 Hz | 300 | – |

`tele` (~1/min), `log`, `alert` usw. fallen daneben nicht ins Gewicht. Eine `data`-Nachricht mit vier TCS3448-Messungen ist ~1,4 KB JSON. Im Ingestor ergibt sie eine Zeile in `raw_messages`; der `processor` macht daraus eine in `measurements` und vier in `tcs_captures`.

### Was „schnell“ und „ressourcenschonend“ hier heißt

- **Latenz:** Bis die Daten in Grafana erscheinen, reichen Sekunden; die Auswertung läuft erst nach dem Ende einer Messreihe.
- **Durchsatz:** Im Normalbetrieb unkritisch. Er zählt nach einem Ausfall des Ingestors oder der DB, wenn der Broker einen Rückstau zustellt.
- **Ressourcen:** Ingestor, beide Datenbanken, Mosquitto, Grafana und Prometheus teilen sich einen Host. Gespart werden CPU-Zeit, Arbeitsspeicher und Schreibzugriffe (WAL, `fsync`).
- **Zuverlässigkeit** darf dafür nicht sinken: Eine Nachricht, die der Broker als zugestellt betrachtet, muss in der DB stehen.

## Messungen

**Aufbau:** TimescaleDB 2.30.1-pg18 mit den Migrationen `001`–`006` dieses Repos, Mosquitto 2.1.2, Python 3.14.8, paho-mqtt 2.1.0, psycopg 3.3.6, Pydantic 2.13.5, `datenspec` v0.3.0 (Schema v2). Alles auf einem Host (Container mit 4 vCPU, 16 GB RAM), Verbindungen über `localhost`. Die CPU-Zeit von DB und Broker stammt aus der cgroup des jeweiligen Containers, die des Ingestors aus `/proc`. Jede Variante lief einmal; Unterschiede unter ~10 % sind Rauschen. Absolute Werte hängen vom Host ab, die Verhältnisse sind übertragbar.

### M1: Parsen und Validieren

`bench_parse.py`, 20.000 `data`-Nachrichten, Median aus fünf Durchläufen:

| Variante | µs/Nachricht | max. Nachrichten/s (ein Kern) |
|---|---|---|
| `json.loads` (Standardbibliothek) | 19,5 | 51.000 |
| `orjson.loads` | 6,5 | 153.000 |
| `msgspec.json.decode` (ohne Modell) | 6,0 | 167.000 |
| Pydantic `validate_json` (`datenspec`) | 39,3 | 25.400 |
| Pydantic `validate_python(orjson.loads(…))` | 35,1 | 28.500 |
| `validate_json` + Abbildung auf Zeilen | 54,0 | 18.500 |

Vollständiges Validieren mit den Pydantic-Modellen und Abbilden auf Zeilen kostet ~54 µs. Bei 30 Nachrichten/s sind das 1,6 ms CPU pro Sekunde, also **0,16 % eines Kerns**. Das Parsen ist kein Hebel. Nach ADR 0003 fällt es im `processor` an, nicht im Ingestor.

### M2: Schreiben in die Rohdaten-DB

`bench_db.py`, 6.000 `data`-Nachrichten (je 6 Zeilen), eine Verbindung als Rolle `ingestor`; CPU und WAL pro Nachricht:

| Strategie | Batch | Nachrichten/s | Client µs | DB µs | WAL Bytes |
|---|---|---|---|---|---|
| `naive`: ein `INSERT` pro Zeile, eine Transaktion pro Nachricht | 1 | 154 | 1.525 | 3.757 | 4.752 |
| wie oben, `synchronous_commit = off` | 1 | 170 | 1.495 | 3.599 | 4.717 |
| `executemany` (psycopg-Pipeline-Modus) | 1 | 174 | 1.244 | 3.573 | 4.731 |
| `naive` | 30 | 189 | 1.206 | 3.435 | 4.556 |
| `executemany` | 30 | 362 | 333 | 2.674 | 4.564 |
| `unnest`: ein `INSERT … SELECT FROM unnest(…)` pro Tabelle | 30 | 1.214 | 296 | 482 | 4.434 |
| `copy`: `COPY`, Datentabellen über temporäre Tabelle | 30 | 1.416 | 102 | 515 | 4.407 |
| `executemany` | 1000 | 389 | 244 | 2.561 | 4.566 |
| `unnest` | 300 | 1.570 | 223 | 437 | 4.538 |
| `unnest` | 1000 | 2.189 | 228 | 230 | 4.433 |
| `copy` | 300 | 2.309 | 49 | 399 | 4.389 |
| `copy` | 1000 | 2.524 | 44 | 389 | 4.440 |
| `copy`, `synchronous_commit = off` | 30 | 1.490 | 95 | 509 | 4.464 |

Auffällig ist die **DB-Seite**: ~3,5 ms CPU pro Nachricht bei Einzel-Statements, ~0,5 ms bei mehrzeiligen. `EXPLAIN ANALYZE` eines einzelnen `INSERT` in `measurements` zeigt die Ursache: ~0,2 ms für das Routing in den Chunk (`ModifyHypertable`) und je ~0,1–0,15 ms für die beiden FK-Trigger (`boots`, `runs`), bei einer Planungszeit von 0,04 ms. Diese Fixkosten fallen **pro Statement** an. Mehrzeilige Statements (`unnest`, `COPY`) verteilen sie auf alle Zeilen; `executemany` spart zwar Roundtrips und Client-CPU, schickt aber weiterhin ein Statement pro Zeile.

`synchronous_commit = off` bringt hier nichts: Der Engpass ist CPU, nicht `fsync`, und mit Batches gibt es ohnehin nur noch einen Commit pro Sekunde. Das WAL-Volumen (~4,5 KB pro Nachricht) hängt nur von den Daten ab, nicht von der Strategie.

**Speicher:** Nach dem Lauf belegen 6.000 Nachrichten ~3,5 KB pro Nachricht (`raw_messages` 1,8 KB, `tcs_captures` 1,4 KB, `measurements` 0,27 KB, jeweils mit Indizes). Bei 30 Nachrichten/s sind das ~9 GB pro Tag, bei 3/s ~0,9 GB. Das deckt sich mit der Schätzung in ADR 0001, D1.

**Einordnung nach ADR 0003:** Der Ingestor schreibt nur noch `raw_messages`. Für ihn zählt die Erkenntnis „ein Statement pro Batch statt pro Zeile“; `raw_messages` hat keine FK-Trigger, die Fixkosten pro Statement sind kleiner. Die Zahlen für `measurements` und `tcs_captures` gelten für den `processor`. **(angepasst durch ADR 0009)** Der `processor` schreibt per `COPY` direkt in die Zieltabellen, ohne temporäre Tabelle und ohne `ON CONFLICT`; Kopien erkennt er vorher über `raw_processing` ([ADR 0009](0009-processor.md), A2).

### M3: Ende zu Ende

`run_e2e.py`: simulierte Picos (je ein MQTT-Client, QoS 1) → Mosquitto → Ingestor-Prototyp → DB. CPU in Prozent **eines** Kerns über die Messdauer; Latenz vom Eintreffen im Ingestor bis zum Commit.

| Szenario | Variante | Ingestor CPU | DB CPU | Broker CPU | Ingestor RAM | Latenz p50 / p95 | Verlust |
|---|---|---|---|---|---|---|---|
| 3 × 1 Hz | naiv | 0,7 % | 1,8 % | 0,1 % | 55 MB | 8 ms / 11 ms | 0 |
| 3 × 1 Hz | Batch + Ack nach Commit | 0,3 % | 1,1 % | 0,1 % | 55 MB | 1,0 s / 1,0 s | 0 |
| 3 × 10 Hz | naiv | 6,5 % | 12,8 % | 0,5 % | 56 MB | 8 ms / 10 ms | 0 |
| 3 × 10 Hz | Batch, Auto-Ack | 1,3 % | 2,6 % | 0,5 % | 56 MB | 0,53 s / 1,03 s | 0 |
| 3 × 10 Hz | Batch + Ack nach Commit | 1,2 % | 2,5 % | 0,3 % | 56 MB | 0,53 s / 1,03 s | 0 |
| 30 × 10 Hz | naiv | 27,1 % | 55,8 % | 2,0 % | 56 MB | (s. u.) | 0 |
| 30 × 10 Hz | Batch + Ack nach Commit | 4,6 % | 8,6 % | 1,5 % | 61 MB | 0,67 s / 1,15 s | 0 |

- Die naive Variante schafft ~150 Nachrichten/s. Bei 300/s staut sich der Rest beim Broker: Nach Sendeende brauchte sie noch ~19 s. Ihre gemessene Latenz (7 ms) enthält diese Wartezeit nicht, weil sie erst ab dem Callback zählt.
- Ack nach Commit kostet gegenüber Auto-Ack nichts Messbares.
- Die DB hat im Leerlauf ~0,3 % CPU (TimescaleDB-Hintergrundjobs). Bei 3 × 1 Hz ist der Ingest also fast kostenlos, egal wie er gebaut ist; der Unterschied zählt bei der Obergrenze und bei Rückstau.
- Der Ingestor-Prozess belegt ~55 MB, fast alles Interpreter und Bibliotheken (Pydantic, psycopg, paho).
- Alle Werte stammen vom ETL-Prototyp (Validierung, drei Tabellen, Platzhalter). Für einen Ingestor nach ADR 0003 sind sie eine obere Schranke; nachgemessen wird mit dem echten Dienst ([Plan](../plan-mqtt-ingest.md), Schritt 9).

**Rückstau** (Ingestor offline, während die Picos senden; dann Start und Abbau aus der persistenten Session; Zeit ab Prozessstart):

| Rückstau | Broker-Konfiguration | Variante | gespeichert | Dauer | Rate | Ingestor RAM |
|---|---|---|---|---|---|---|
| 1.800 (3 × 10 Hz, 60 s) | Repo (`infra/mosquitto/mosquitto.conf`) | Batch + Ack | **1.000 von 1.800** | – | – | 63 MB |
| 18.000 (30 × 10 Hz, 60 s) | angepasst (I9) | naiv | 18.000 | ~127 s | ~140/s | 76 MB |
| 18.000 (30 × 10 Hz, 60 s) | angepasst (I9) | Batch + Ack, `Receive Maximum` 65535 | 18.000 | ~10 s | ~1.850/s | 90 MB |
| 18.000 (30 × 10 Hz, 60 s) | angepasst (I9) | Batch + Ack, `Receive Maximum` 2000 | 18.000 | ~10 s | ~1.730/s | 76 MB |

### M4: Broker-Standardwerte

Mosquitto 2.1.2 (aus der kommentierten `mosquitto.conf` und dem Quellcode der Version):

| Einstellung | Standard | Folge für den Ingest |
|---|---|---|
| `max_queued_messages` | 1000 pro Client | Ist der Ingestor offline, verwirft der Broker ab der 1001. Nachricht. Bei 30 Nachrichten/s nach ~33 s, gemessen: 800 von 1.800 verloren. Bei 3/s nach ~5,5 min. |
| `max_inflight_messages` | 20 pro Client | Bei Ack nach Commit sind alle Nachrichten eines Batches unbestätigt. Ein MQTT-3.1.1-Ingestor bekommt dann nur 20 pro Batch: gemessen ~20 statt 30 Nachrichten/s, der Rückstau wächst. Ein MQTT-v5-Client, der `Receive Maximum` sendet, setzt dieses Limit selbst (`src/property_broker.c`); gemessen ohne Einbruch. |
| `autosave_interval` | 1800 s | Mit `persistence true` schreibt Mosquitto seinen Zustand (Sessions, Warteschlangen, retained) nur alle 30 min und beim Beenden. Ein Absturz des Brokers verliert, was seitdem auflief. |
| `persist_sqlite`-Plugin | – (neu in 2.1) | Schreibt laufend in SQLite, Standard `flush_period` 5 s. Im offiziellen Image enthalten (`/usr/lib/mosquitto_persist_sqlite.so`). |

### M5: Nachmessung mit dem umgesetzten Dienst

`run_e2e.py --modes service` startet statt des Prototyps `python -m pipeline.ingest_mqtt` (Broker mit `infra/mosquitto/mosquitto.conf`, DB mit den aktuellen Migrationen). Gemessen am 2026-10-05 auf einem Mac (Apple Silicon) mit Docker Desktop: DB und Broker laufen dort in einer VM, die absoluten Werte sind **nicht** direkt mit M3 (Linux) vergleichbar. Der Prototyp lässt sich gegen das aktuelle Schema nicht mehr ausführen (schreibt Datentabellen ohne `created_at`, die Rolle `ingestor` darf das nicht mehr); ein Vergleich auf demselben Rechner war deshalb nicht möglich.

| Szenario | Ingestor CPU | DB CPU | Broker CPU | Ingestor RAM | Latenz p50 / p95 | Verlust |
|---|---|---|---|---|---|---|
| 3 × 1 Hz, 60 s | 0,2 % | 0,9 % | 0,1 % | 48 MB | 1,02 s / 1,23 s | 0 |
| 3 × 10 Hz, 60 s | 0,9 % | 1,1 % | 0,4 % | 49 MB | 0,55 s / 1,09 s | 0 |
| 30 × 10 Hz, 30 s | 2,0 % | 2,3 % | 1,1 % | 54 MB | 0,57 s / 1,12 s | 0 |

| Rückstau | gespeichert | Dauer ab Prozessstart | Rate | Batches | Ingestor RAM |
|---|---|---|---|---|---|
| 18.000 (30 × 10 Hz, 60 s) | 18.000 | 2,3 s | ~7.750/s | 19 (Ø ~950) | 65 MB |

- Ingestor und DB brauchen bei der Obergrenze von 30 Nachrichten/s zusammen ~2 % eines Kerns; M3 (ETL-Prototyp, Linux) lag bei ~4 %.
- Der Rückstau wird ~4× schneller abgebaut als mit dem Prototyp (M3: ~1.800/s), weil nur noch `raw_messages` geschrieben wird.
- Bei 3 × 1 Hz senden die Picos gleichzeitig; die Nachrichten eines Takts warten dann fast die ganze Frist, der Median liegt bei ~1 s. Das ist die gewollte Obergrenze aus I4.
- Latenzen aus dem Histogramm `pipeline_mqtt_store_duration_seconds`, linear interpoliert; RAM ist der Stand beim Beenden.

## Optionen

### I1. Umsetzung: eigener Python-Dienst

| Variante | Tradeoff |
|---|---|
| **Eigener Python-Dienst** ✅ | Teilt Dekodierung und Schreiben von `raw_messages` mit dem SD-Importer, kann Ack nach Commit, DUP-/RETAIN-Flags, `ingest_events`, Logging (ADR 0004) und Metriken (ADR 0005) wie die übrigen Dienste, steckt schon im Image. Python kostet Interpreter-Overhead, bei dieser Last aber nur ~0,4 ms CPU pro Nachricht (M3, ETL-Prototyp) und ~55 MB RAM. |
| Telegraf (`mqtt_consumer` → `postgresql`) | Fertig, ein Go-Binary, bestätigt erst nach dem Schreiben (`max_undelivered_messages`). Bildet Messpunkte ab, nicht eine Tabelle mit Rohtext, DUP-/RETAIN-Flags und `decode_note`; keine `ingest_events`, kein gemeinsames Logging und keine gemeinsamen Metriken. |
| Redpanda Connect (Benthos), Node-RED | Konfigurierbare Pipelines bzw. Flows. Dieselbe Lücke: Die Logik müsste in Bloblang bzw. JavaScript nachgebaut werden. Node-RED-Flows sind als JSON zudem schwer zu reviewen und zu testen. |
| Broker mit DB-Anbindung (z. B. EMQX Rule Engine) | Kein eigener Dienst. Ersetzt Mosquitto durch eine deutlich schwerere Erlang-VM, Logik als SQL-Regeln im Broker, ACLs und Last Will neu konfigurieren. |
| Nur `raw_messages` schreiben, in der DB parsen (Trigger/Prozedur) | Ingestor minimal. Zweiter Parser in PL/pgSQL ohne die Validierung der Pydantic-Modelle, schwer testbar. ADR 0003 trennt ebenfalls Anlanden und Parsen, parst aber in Python im `processor`. |
| Kompilierter Dienst (Rust, Go) | Wenige MB RAM, wenig CPU. Zweite Sprache und zweiter Parser. Der Gewinn ist klein, weil die DB den größeren Teil der Kosten trägt (M3: DB ~2× Ingestor). |

**Begründung:** Die Kosten liegen in der DB, nicht im Python-Code (M1, M3). Ein fertiges Werkzeug spart wenig Rechenzeit, verliert aber Ack nach Commit samt Flags, `decode_note` und `ingest_events` sowie die gemeinsame Einrichtung von Logging, Metriken und Konfiguration.

### I2. Nebenläufigkeit: Netzwerkthread + Writer-Thread

| Variante | Tradeoff |
|---|---|
| Alles im `on_message`-Callback (naiv) | Einfach; paho sendet das PUBACK nach dem Callback, also nach dem Commit. Der Netzwerkthread blockiert ~7 ms pro Nachricht, maximal ~150 Nachrichten/s. Hängt die DB, bleiben auch die Keepalive-PINGs liegen und der Broker trennt die Verbindung. |
| **paho-Netzwerkthread + Writer-Thread** ✅ | Der Callback legt die Nachricht nur in eine Queue; der Writer-Thread dekodiert, schreibt und bestätigt. Netzwerk nie blockiert, Batching ergibt sich von selbst. `client.ack()` ist threadsicher. Etwas mehr Code (Queue, geordnetes Beenden). |
| asyncio (aiomqtt + psycopg async) | Ein Thread, elegant bei vielen Verbindungen. aiomqtt 2.5 kennt kein `manual_ack`, bestätigt also vor dem Commit (I3). Bei einer MQTT- und einer DB-Verbindung kein Vorteil. |
| Mehrere Instanzen über Shared Subscription (`$share/…`) | Skaliert horizontal, übersteht den Ausfall einer Instanz. Reihenfolge pro Pico nicht mehr garantiert; `ingest_events` und die View `ingest_connections` setzen einen einzigen Ingestor voraus (ADR 0004, G3). Bei ≤ 300 Nachrichten/s unnötig. |

Das GIL ist kein Engpass: Der Writer-Thread verbringt die meiste Zeit in der DB (I/O, GIL frei), der Netzwerkthread fast nur in `select`.

### I3. Bestätigung: PUBACK erst nach dem Commit

| Variante | Tradeoff |
|---|---|
| Auto-Ack beim Empfang | Einfach. Stirbt der Ingestor, ist bis zu ein Batch (≤ 1 s) bestätigt, aber nicht gespeichert. Diese Daten gibt es dann nur noch auf der SD-Karte. |
| **Ack nach Commit (`manual_ack=True`)** ✅ | At-least-once bis in die DB: Was nicht committet ist, stellt der Broker nach dem Neustart erneut zu; `raw_messages` speichert die Wiederholung (gewollt, ADR 0001, A4), der `processor` markiert sie als `duplicate`. Gemessen ohne Mehrkosten (M3). Voraussetzung: MQTT v5 mit `Receive Maximum` ≥ Batchgröße, sonst greift `max_inflight_messages` (M4). |

Das ist dieselbe Zusage, die die naive Variante nebenbei liefert, nur ohne deren Kosten.

**Nur Nachrichten der aktuellen Verbindung bestätigen.** Packet-IDs gelten pro Session und werden nach einem PUBACK wiederverwendet. Bricht die Verbindung zwischen Empfang und Commit ab, stellt der Broker die unbestätigten Nachrichten nach dem Wiederverbinden erneut zu (DUP-Flag). Ein spätes PUBACK für die alte Kopie könnte dann eine **andere** Nachricht mit derselben Packet-ID bestätigen, die noch nicht committet ist. Deshalb trägt jede empfangene Nachricht die Nummer der Verbindung, auf der sie kam; nach dem Commit werden nur Nachrichten der aktuellen Verbindung bestätigt. `on_connect`/`on_disconnect` zählen die Nummer unter einer Sperre hoch, und Prüfen und Senden des PUBACK geschehen unter derselben Sperre; sonst könnte paho genau dazwischen neu verbinden. PUBACKs gehen in Empfangsreihenfolge (MQTT v5, 4.6), auch wenn ein Batch beim Fehlersuchen geteilt wurde. Die alten Kopien stehen dann doppelt in `raw_messages`, der `processor` erkennt sie.

### I4. Batching: 1 s oder 1000 Nachrichten

| Variante | Tradeoff |
|---|---|
| Kein Batching (eine Transaktion pro Nachricht) | ~8 ms bis zur DB. 5–6× mehr CPU, Durchsatz ~150/s (M2, M3). |
| **Spätestens nach 1 s oder 1000 Nachrichten** ✅ | Median ~0,5 s, p95 ~1 s bis zur DB; bei 30/s ~30 Nachrichten pro Batch, bei Rückstau 1000. Entspricht §4.4. |
| 5–10 s | Etwas weniger DB-CPU (bei 300er-Batches 0,40 statt 0,52 ms pro Nachricht, M2), Live-Ansicht in Grafana spürbar träger. |

**Wichtig bei der Batch-Bildung:** Der Writer nimmt immer alles mit, was schon in der Queue wartet, und wartet nur auf neue Nachrichten höchstens bis zur Frist. Der erste Prototyp verglich die Frist mit dem Eintreffen der ältesten Nachricht im Batch. Bei Rückstau hatte jede wartende Nachricht ihre Frist schon überschritten, jeder Batch bestand aus einer Nachricht, und der Ingestor fiel auf die Geschwindigkeit der naiven Variante zurück (gemessen: 16.002 Batches für 18.000 Nachrichten, ~155/s statt ~1.800/s).

`max_batch` begrenzt die Transaktionsgröße bei Rückstau; 1000 Nachrichten sind 1000 Zeilen in `raw_messages` und ~1,4 MB Payload.

### I5. SQL: `COPY`

| Variante | Tradeoff |
|---|---|
| Ein `INSERT` pro Zeile | Einfach. Fixkosten pro Statement (M2). |
| `executemany` | Weniger Roundtrips und Client-CPU, aber weiterhin ein Statement pro Zeile. |
| `INSERT … SELECT FROM unnest(array, …)` | Ein Statement pro Batch; Spaltentypen als Array-Casts. |
| **`COPY … FROM STDIN` direkt in `raw_messages`** ✅ | Ein Statement pro Batch, am wenigsten Client-CPU (M2). `raw_messages` braucht keine Konfliktbehandlung (Duplikate bleiben, ADR 0001, A4), also auch keine temporäre Tabelle. `COPY` braucht nur das Recht `INSERT`. |

Der Weg über eine temporäre Tabelle mit `INSERT … SELECT … ON CONFLICT DO NOTHING` (M2) betrifft die Datentabellen und damit den `processor`. Seltene Nachrichten mit Zustandslogik (`run`, `info`, `session`, …) gibt es im Ingestor nicht mehr; sie sind dort gewöhnliche Zeilen in `raw_messages`.

### I6. Commit: `synchronous_commit` bleibt an

| Variante | Tradeoff |
|---|---|
| **`on`** ✅ | Ein bestätigter Commit übersteht einen Absturz der DB. Mit Batches nur ein `fsync` pro Sekunde. |
| `off` für die Sitzung des Ingestors | Spart bei Einzel-Commits etwas (gemessen ~10 %), mit Batches nichts. Ein DB-Absturz verliert die letzten bis zu ~0,6 s (3 × `wal_writer_delay`), die der Ingestor aber schon bestätigt hat (I3). |

### I7. Validierung: Pydantic-Modelle unverändert (gilt für den `processor`)

Nach ADR 0003 validiert der Ingestor nicht. Die Abwägung bleibt als Grundlage für den `processor` stehen.

| Variante | Tradeoff |
|---|---|
| **`record_adapter.validate_json` aus `datenspec`** ✅ | Ein Modell als Vertrag für Firmware, SD-Importer und Ingestor. ~39 µs pro Nachricht (M1). |
| `orjson.loads` + `validate_python` | ~10 % schneller, zusätzliche Abhängigkeit; bei 0,16 % CPU-Anteil ohne Wirkung. |
| msgspec mit eigenen Structs | Deutlich schneller (schon das untypisierte Dekodieren braucht nur ~6 µs, M1), aber ein zweites Modell neben dem Vertrag. |
| Nicht validieren, nur auf Spalten abbilden | Spart ~39 µs. Fehler fallen erst als `CHECK`-Verletzung in der DB auf und reißen dann den ganzen Batch mit (siehe unten). |

### I8. Platzhalter: bekannte Schlüssel im Speicher (gilt für den `processor`)

Nach ADR 0003 legt der Ingestor keine Platzhalter an. Die Überlegung bleibt als Grundlage für den `processor` stehen; dort gibt es nur einen Schreiber, der Speicher-Cache ist also sicher.

Damit die FKs (ADR 0001, B2) greifen, muss es zu jeder Zeile `devices`, `boots` und `runs` geben. Ein `SELECT` pro Nachricht wäre ein zusätzliches Statement mit den Fixkosten aus M2. Stattdessen merkt sich der Ingestor die bekannten `(device_id, boot_id, run_id)` in einem Set und legt Platzhalter nur beim ersten Auftreten an (`INSERT … ON CONFLICT DO NOTHING`), in derselben Transaktion wie der Batch. Nach einem Neustart ist das Set leer; die ersten Nachrichten jedes Picos lösen dann je ein `ON CONFLICT DO NOTHING` aus, das nichts ändert. Den Anker `boots.ts_anchor` liefert dasselbe `INSERT`, er wird nie überschrieben. Das Set wächst um einen Eintrag pro Messreihe.

### I9. Broker-Konfiguration

| Einstellung | Wert (entschieden 2026-10-05) | Begründung |
|---|---|---|
| `max_queued_messages` / `max_queued_bytes` | `0` / `536870912` (512 MiB) | Rückstau nach Bytes statt nach Anzahl begrenzen. 512 MiB sind ~380.000 Nachrichten: bei 30/s ~3,5 h, bei 3/s ~35 h Ausfall des Ingestors. Was darüber hinausgeht, liegt noch auf der SD-Karte (nur `data`). Der Broker hält die Warteschlange im RAM; der tatsächliche Bedarf liegt über der Grenze und wird im Rückstau-Test gemessen. |
| Persistenz | wählbar über `MQTT_PERSISTENCE`: `sqlite` (Standard, `global_plugin /usr/lib/mosquitto_persist_sqlite.so`), `snapshot` (`persistence true`), `none` | Das SQLite-Plugin schreibt Änderungen fortlaufend (Standard alle 5 s) statt eines kompletten Schnappschusses alle `autosave_interval` (Standard 1800 s). Plugin und `persistence true` schließen sich aus. `none` für schnelle lokale Läufe. |
| `max_inflight_messages` | Standard (20) | Wirkt nicht auf den MQTT-v5-Ingestor (`Receive Maximum`, I3). Ein versehentlich mit 3.1.1 gestarteter Ingestor fiele auf ~20 Nachrichten pro Batch zurück; das zeigt `pipeline_mqtt_batch_messages`. |
| `persistent_client_expiration` | 7 Tage | Sessions von MQTT-3.1.1-Clients (Picos, Simulator) laufen sonst nie ab und sammeln Befehle; ein Pico, der länger aus war, bekäme alte Befehle. Verkürzt die 7 Tage des Ingestors nicht. |

**Umsetzung:** Mosquitto liest nur seine eigene Datei und kennt keine Umgebungsvariablen. `infra/mosquitto/mosquitto.conf` enthält die festen Werte ohne Persistenz; ein Startskript `infra/mosquitto/start.sh` hängt beim Start die Zeilen für `MQTT_PERSISTENCE` an eine Kopie an und startet Mosquitto ([Plan](../plan-mqtt-ingest.md), 8.3). Einzige Variable ist `MQTT_PERSISTENCE`.

| Variante | Tradeoff |
|---|---|
| **Konfiguration beim Start erzeugen** ✅ | Wahl per `.env`, weitere Variablen später im Skript ergänzbar. Ein Skript im Broker-Container; die tatsächliche Konfiguration steht erst zur Laufzeit fest (das Skript gibt sie aus). |
| Konfigurationsschnipsel per Variable einbinden (`include_dir`) | Reine Mosquitto-Mittel. Nur zwischen fertigen Dateien wählbar. |
| fest in `mosquitto.conf` | Am einfachsten. Wechsel nur per Dateiänderung. |

Auf Ingestor-Seite: feste Client-ID, `clean_start=False` mit `SessionExpiryInterval` (7 Tage) und `Receive Maximum` = 2000 (2 × `max_batch`). Letzteres begrenzt auch den Speicher des Ingestors bei Rückstau: Beim Abbau von 18.000 Nachrichten wuchs er mit 65535 auf ~90 MB, weil der Broker alles auf einmal zustellte, mit 2000 nur auf ~76 MB bei gleicher Dauer (M3).

**Geprüft (2026-10-05):** Retained-Nachricht veröffentlichen, 6 s warten, Broker mit `docker kill` hart beenden und neu starten: mit `sqlite` ist die Nachricht noch da, mit `snapshot` verloren. Das Plugin lädt mit `global_plugin` im Image 2.1.2. Die Integrationstests „Broker-Neustart bei unbestätigtem Batch“ und „Rückstau und Broker-Persistenz“ laufen mit `sqlite` ohne Verlust.

### I10. Außerhalb dieses Repos: Pico-Seite

| Variante | Tradeoff |
|---|---|
| **Eine Nachricht pro Datensatz (Stand)** ✅ | Gleiches Format wie die SD-Zeile, ein Datensatz geht einzeln verloren oder an. |
| Mehrere Datensätze pro MQTT-Nachricht bündeln | Weniger Overhead für WLAN und Broker, spart Energie auf dem Pico. Ändert den Vertrag; MQTT- und SD-Format laufen auseinander. Für die Pipeline unnötig. |
| Binärformat (CBOR, MessagePack) | Kleinere Nachrichten (nicht gemessen). Neuer Parser, JSONL auf der SD-Karte bleibt; Parsen ist ohnehin kein Engpass (M1). |

## Empfohlener Aufbau

```mermaid
flowchart LR
    B[Mosquitto] -- "QoS 1, MQTT v5<br/>Receive Maximum 2000" --> N[paho-Netzwerkthread<br/>on_message: nur Queue]
    N --> Q[(Queue)]
    Q --> W[Writer-Thread]
    W -- "1 Transaktion pro Batch<br/>COPY raw_messages" --> DB[(Rohdaten-DB)]
    W -- "PUBACK nach Commit" --> B
    N -. "connected / disconnected<br/>mit Zeitstempel" .-> Q
    W -- "ingest_events im selben Batch" --> DB
```

Writer-Schleife:

1. Erste Nachricht abwarten; dann alles mitnehmen, was in der Queue liegt; auf weitere höchstens bis 1 s nach der ersten warten, bis 1000 Nachrichten.
2. Jede Nachricht dekodieren (`payload` als Text, `decode_note`) und `device_id` aus dem Topic ableiten, nur bei Topics, die ein Pico sendet. Kein Parsen des Inhalts.
3. In einer Transaktion: zuerst die Verbindungsereignisse aus der Queue nach `ingest_events` (mit dem Zeitstempel aus dem Callback, ADR 0004, G2) in einem eigenen Savepoint, dann `COPY` nach `raw_messages`. Scheitert ein Ereignis, wird es verworfen (ERROR); die Nachrichten werden nie wegen eines Ereignisses zurückgehalten.
4. Commit, dann die PUBACKs der Nachrichten aus der aktuellen Verbindung (I3), dann Metriken.

**Fehlerbehandlung:**

- **DB nicht erreichbar:** neu verbinden mit Backoff (`DbOutage`, ADR 0004, D3), denselben Batch erneut schreiben, nichts bestätigen. Der Broker hält die Nachrichten; `Receive Maximum` begrenzt, wie viele im Ingestor auflaufen. War der Ausgang des Commits unbekannt (Verbindung beim Commit gerissen), kann der Batch doppelt in `raw_messages` landen; der `processor` erkennt das.
- **Eine Zeile verletzt eine Bedingung von `raw_messages`:** Mit der Dekodierung und der Prüfung der `device_id` aus dem Topic sollte das nicht vorkommen. Tritt es doch auf, wird der Batch zurückgerollt und halbiert, bis die Nachricht gefunden ist. Für sie wird eine Ersatzzeile gespeichert (`device_id` `NULL`, `payload` als Base64 der Originalbytes, `decode_note` mit Grund und SQLSTATE) und bestätigt; scheitert auch das, CRITICAL und Ende ohne Ack.
- **Schema-, Rechte- oder Programmfehler** (`ProgrammingError`, `NotSupportedError`, `InternalError`, eigene Ausnahmen): nichts bestätigen, 5 Versuche mit wachsender Pause (~30 s), dann CRITICAL und Ende mit Exit 1; der Broker hält die Nachrichten. Vorübergehende Fehler (`OperationalError`, auch SQLSTATE-Klasse 53) werden unbegrenzt wiederholt ([Plan](../plan-mqtt-ingest.md), 4.5).
- **Session von anderer Instanz übernommen:** nicht neu verbinden, CRITICAL und Ende. Zwei Ingestoren mit derselben Client-ID würden sich sonst endlos gegenseitig trennen (im Test beobachtet: jede Sekunde). Mosquitto 2.1.2 schickt dabei ein DISCONNECT **ohne** Reason Code, das nach MQTT 5 als 0 („Normal disconnection“) gilt, statt 142; nur das Broker-Log nennt „session taken over“. Erkannt wird die Übernahme deshalb an einem DISCONNECT vom Server mit Code 0 oder 142. Ein Neustart des Brokers kommt nicht als DISCONNECT vom Server an (gemessen: Code 128, ohne Paket) und führt weiter zum Neuverbinden.
- **Beenden (SIGTERM):** laufenden Batch beenden, was in der Queue liegt schreiben und bestätigen, dann `DISCONNECT` und auf `on_disconnect` warten, dann den Rest der Queue samt `disconnected` und als letztes Ereignis `stop` schreiben. So steht `disconnected` immer vor `stop`, und `ingest_connections` erkennt einen geordneten Stopp. Die Session bleibt dank `SessionExpiryInterval` erhalten; was nach dem Leeren der Queue noch kam, ist gespeichert, aber nicht bestätigt, und kommt beim nächsten Start erneut.

**Metriken:** ADR 0005, B2, dazu Füllstand der Queue, Batchgröße und Alter der ältesten unbestätigten Nachricht.

**Alarme:** Der Verzugs-Alarm (ADR 0005, A4) sieht nur Nachrichten, die schon in `raw_messages` stehen; ein toter oder getrennter Ingestor fiele nicht auf. Deshalb drei eigene Regeln: Ingestor nicht erreichbar, nicht mit dem Broker verbunden, bestätigt nicht mehr (ADR 0005, C2).

## Folgen

- Latenz bis zur DB ~0,5 s (Median), höchstens ~1 s plus Schreibdauer (M5). Für Grafana-Dashboards mit einigen Sekunden Aktualisierung unkritisch; hinzu kommt der Verzug des `processor`.
- Bei der Obergrenze von 30 Nachrichten/s ~2 % eines Kerns für Ingestor und DB (M5), Ingestor ~50 MB RAM.
- Keine Nachricht ist bestätigt, die nicht in der DB steht. Nach einem Absturz des Ingestors kommen Wiederholungen mit DUP-Flag in `raw_messages`; der `processor` markiert sie als `duplicate`.
- `infra/mosquitto/mosquitto.conf` muss angepasst werden (I9), sonst verliert der Broker bei einem Ausfall des Ingestors von mehr als ~33 s Daten (bei 30/s).

## Offene Punkte

- ACLs für den Broker: umgesetzt in [ADR 0007](0007-mqtt-zugriff.md); vorerst ohne Verschlüsselung.
- Nach der ersten echten Messreihe auf dem Pipeline-Host nachmessen (`run_e2e.py --modes service`), auch den RAM des Brokers bei voller Warteschlange.
- Die Abwägungen I7 und I8 sowie die Messungen zu den Datentabellen (M2) in den Plan für den `processor` übernehmen.
