# ADR 0003: MQTT-Ingest schnell und ressourcenschonend

Stand: 2026-10-02
Status: vorgeschlagen

Grundlage sind [`docs/architecture.md`](../architecture.md) §4.4, [ADR 0001](0001-rohdaten-db.md) und [ADR 0002](0002-rohdaten-db-spalten.md). Dieses Dokument untersucht, wie der MQTT-Ingestor (`src/pipeline/ingest_mqtt/`) Nachrichten schnell und mit wenig CPU, Arbeitsspeicher und Schreiblast in die Rohdaten-DB bringt, ohne die Zusagen der Architektur (keine stillen Verluste, idempotente Importe, Rohdaten unverändert) aufzuweichen. Die Optionen sind, soweit möglich, gemessen; Skripte und Anleitung liegen in [`benchmarks/mqtt_ingest/`](../../benchmarks/mqtt_ingest/).

## Überblick

| Bereich | Empfehlung |
|---|---|
| Umsetzung | eigener Python-Dienst mit paho-mqtt und psycopg 3, kein fertiges Ingest-Werkzeug (I1) |
| Nebenläufigkeit | paho-Netzwerkthread nimmt nur entgegen, ein Writer-Thread parst und schreibt (I2) |
| Bestätigung | MQTT v5, `manual_ack`: PUBACK erst nach dem Commit (I3) |
| Batching | Micro-Batches: spätestens nach 1 s oder 1000 Nachrichten, eine Transaktion pro Batch (I4) |
| SQL | `COPY`: direkt in `raw_messages`, für die Datentabellen über eine temporäre Tabelle mit `ON CONFLICT DO NOTHING` (I5) |
| Commit | `synchronous_commit` bleibt `on` (I6) |
| Validierung | unverändert mit den Pydantic-Modellen aus `datenspec` (I7) |
| Platzhalter | bekannte Picos, Boots und Messreihen im Speicher merken (I8) |
| Broker | Warteschlange pro Client deutlich vergrößern, Persistenz über das SQLite-Plugin (I9) |

Gemessener Effekt bei 3 Picos × 10 Hz (30 `data`-Nachrichten/s) gegenüber dem naiven Ansatz (eine Transaktion pro Nachricht im Callback): CPU von Ingestor und DB zusammen **etwa 19 % → 4 % eines Kerns**, Abbau eines Rückstaus von 18.000 Nachrichten **~140 → ~1.800 Nachrichten/s**. Der Preis ist eine Latenz bis zur DB von ~0,5 s (Median) statt ~8 ms.

## Kontext

### Was der Ingestor leisten muss

Aus architecture.md §4.4 und ADR 0001/0002:

- **jede** empfangene Nachricht unverändert in `raw_messages`, mit DUP- und RETAIN-Flag, auch Duplikate und unlesbare Nachrichten (`parse_error`)
- parsen und validieren mit demselben Parser wie der SD-Importer (Prinzip 1)
- `data` in `measurements` und die TCS3448-Messungen in `tcs_captures`, in derselben Transaktion
- idempotent über die Unique-Keys (`ON CONFLICT DO NOTHING`)
- Platzhalter in `devices`, `boots`, `runs`, `sessions` für unbekannte Schlüssel (FKs werden sofort geprüft), fester Zeitanker `boots.ts_anchor`
- Zustandswechsel der Messreihen (`runs`, `run_events`), Timeout auf `aborted`
- „schreibt gepuffert, etwa einmal pro Sekunde als Batch“ (§4.4)
- Metriken für Prometheus

### Last

| Fall | Picos × Rate | `data`/s | Quelle |
|---|---|---|---|
| erwartet | 3 × 0,25–1 Hz | 0,75–3 | ADR 0001, D1 |
| Obergrenze | 3 × 10 Hz | 30 | architecture.md, Randbedingungen |
| Reserve (Stresstest) | 30 × 10 Hz | 300 | – |

`tele` (~1/min), `log`, `alert` usw. fallen daneben nicht ins Gewicht. Eine `data`-Nachricht mit vier TCS3448-Messungen ist ~1,4 KB JSON und ergibt sechs Zeilen: eine in `raw_messages`, eine in `measurements`, vier in `tcs_captures`.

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

Vollständiges Validieren mit den Pydantic-Modellen und Abbilden auf Zeilen kostet ~54 µs. Bei 30 Nachrichten/s sind das 1,6 ms CPU pro Sekunde, also **0,16 % eines Kerns**. Das Parsen ist kein Hebel.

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

## Optionen

### I1. Umsetzung: eigener Python-Dienst

| Variante | Tradeoff |
|---|---|
| **Eigener Python-Dienst** ✅ | Teilt Parser und Abbildung mit dem SD-Importer (Prinzip 1), kann Platzhalter, Zeitanker, Messreihen-Zustände und die DUP-/RETAIN-Flags abbilden, steckt schon im Image. Python kostet Interpreter-Overhead, bei dieser Last aber nur ~0,4 ms CPU pro Nachricht (M3) und ~55 MB RAM. |
| Telegraf (`mqtt_consumer` → `postgresql`) | Fertig, ein Go-Binary, bestätigt erst nach dem Schreiben (`max_undelivered_messages`). Bildet nur Messpunkte ab: keine Platzhalter vor FKs, kein Zeitanker, keine Zustände, keine Aufteilung `data` → `measurements` + `tcs_captures` in einer Transaktion. Zweiter Parser neben dem SD-Importer. |
| Redpanda Connect (Benthos), Node-RED | Konfigurierbare Pipelines bzw. Flows. Dieselbe Lücke: Die Logik müsste in Bloblang bzw. JavaScript nachgebaut werden. Node-RED-Flows sind als JSON zudem schwer zu reviewen und zu testen. |
| Broker mit DB-Anbindung (z. B. EMQX Rule Engine) | Kein eigener Dienst. Ersetzt Mosquitto durch eine deutlich schwerere Erlang-VM, Logik als SQL-Regeln im Broker, ACLs und Last Will neu konfigurieren. |
| Nur `raw_messages` schreiben, in der DB parsen (Trigger/Prozedur) | Ingestor minimal. Zweiter Parser in PL/pgSQL ohne die Validierung der Pydantic-Modelle, schwer testbar; die Kosten pro Zeile verschieben sich nur in die DB. |
| Kompilierter Dienst (Rust, Go) | Wenige MB RAM, wenig CPU. Zweite Sprache und zweiter Parser. Der Gewinn ist klein, weil die DB den größeren Teil der Kosten trägt (M3: DB ~2× Ingestor). |

**Begründung:** Die Kosten liegen in der DB, nicht im Python-Code (M1, M3). Ein fertiges Werkzeug spart wenig Rechenzeit, verliert aber die Logik, die ADR 0001/0002 vom Ingest verlangen, und bricht mit dem gemeinsamen Parser.

### I2. Nebenläufigkeit: Netzwerkthread + Writer-Thread

| Variante | Tradeoff |
|---|---|
| Alles im `on_message`-Callback (naiv) | Einfach; paho sendet das PUBACK nach dem Callback, also nach dem Commit. Der Netzwerkthread blockiert ~7 ms pro Nachricht, maximal ~150 Nachrichten/s. Hängt die DB, bleiben auch die Keepalive-PINGs liegen und der Broker trennt die Verbindung. |
| **paho-Netzwerkthread + Writer-Thread** ✅ | Der Callback legt die Nachricht nur in eine Queue; der Writer-Thread parst, schreibt und bestätigt. Netzwerk nie blockiert, Batching ergibt sich von selbst. `client.ack()` ist threadsicher. Etwas mehr Code (Queue, geordnetes Beenden). |
| asyncio (aiomqtt + psycopg async) | Ein Thread, elegant bei vielen Verbindungen. aiomqtt 2.5 kennt kein `manual_ack`, bestätigt also vor dem Commit (I3). Bei einer MQTT- und einer DB-Verbindung kein Vorteil. |
| Mehrere Instanzen über Shared Subscription (`$share/…`) | Skaliert horizontal, übersteht den Ausfall einer Instanz. Reihenfolge pro Pico nicht mehr garantiert, Platzhalter-Cache und Run-Timeouts pro Instanz. Bei ≤ 300 Nachrichten/s unnötig. |

Das GIL ist kein Engpass: Der Writer-Thread verbringt die meiste Zeit in der DB (I/O, GIL frei), der Netzwerkthread fast nur in `select`.

### I3. Bestätigung: PUBACK erst nach dem Commit

| Variante | Tradeoff |
|---|---|
| Auto-Ack beim Empfang | Einfach. Stirbt der Ingestor, ist bis zu ein Batch (≤ 1 s) bestätigt, aber nicht gespeichert. Diese Daten gibt es dann nur noch auf der SD-Karte. |
| **Ack nach Commit (`manual_ack=True`)** ✅ | At-least-once bis in die DB: Was nicht committet ist, stellt der Broker nach dem Neustart erneut zu; die Unique-Keys fangen Wiederholungen ab, `raw_messages` zählt sie (gewollt, ADR 0001, A4). Gemessen ohne Mehrkosten (M3). Voraussetzung: MQTT v5 mit `Receive Maximum` ≥ Batchgröße, sonst greift `max_inflight_messages` (M4). |

Das ist dieselbe Zusage, die die naive Variante nebenbei liefert, nur ohne deren Kosten.

### I4. Batching: 1 s oder 1000 Nachrichten

| Variante | Tradeoff |
|---|---|
| Kein Batching (eine Transaktion pro Nachricht) | ~8 ms bis zur DB. 5–6× mehr CPU, Durchsatz ~150/s (M2, M3). |
| **Spätestens nach 1 s oder 1000 Nachrichten** ✅ | Median ~0,5 s, p95 ~1 s bis zur DB; bei 30/s ~30 Nachrichten pro Batch, bei Rückstau 1000. Entspricht §4.4. |
| 5–10 s | Etwas weniger DB-CPU (bei 300er-Batches 0,40 statt 0,52 ms pro Nachricht, M2), Live-Ansicht in Grafana spürbar träger. |

**Wichtig bei der Batch-Bildung:** Der Writer nimmt immer alles mit, was schon in der Queue wartet, und wartet nur auf neue Nachrichten höchstens bis zur Frist. Der erste Prototyp verglich die Frist mit dem Eintreffen der ältesten Nachricht im Batch. Bei Rückstau hatte jede wartende Nachricht ihre Frist schon überschritten, jeder Batch bestand aus einer Nachricht, und der Ingestor fiel auf die Geschwindigkeit der naiven Variante zurück (gemessen: 16.002 Batches für 18.000 Nachrichten, ~155/s statt ~1.800/s).

`max_batch` begrenzt die Transaktionsgröße bei Rückstau; 1000 Nachrichten sind ~6000 Zeilen und ~1,4 MB Payload.

### I5. SQL: `COPY`

| Variante | Tradeoff |
|---|---|
| Ein `INSERT` pro Zeile | Einfach. ~3,8 ms DB-CPU pro Nachricht (M2). |
| `executemany` | Weniger Roundtrips und Client-CPU, aber weiterhin ein Statement pro Zeile, DB-CPU kaum besser (~2,5 ms). |
| `INSERT … SELECT FROM unnest(array, …)` | Ein Statement pro Tabelle und Batch, ~0,5 ms DB-CPU. Ohne temporäre Tabelle; Spaltentypen müssen als Array-Casts angegeben werden. |
| **`COPY`** ✅ | Wie `unnest` auf DB-Seite, dazu am wenigsten Client-CPU (~0,1 ms). `raw_messages` braucht keine Konfliktbehandlung und bekommt `COPY` direkt. Für `measurements` und `tcs_captures` `COPY` in eine temporäre Tabelle (`ON COMMIT DELETE ROWS`, einmal pro Verbindung angelegt), dann `INSERT … SELECT … ON CONFLICT DO NOTHING`. |

Der Unterschied zwischen `unnest` und `COPY` ist bei dieser Last klein; `unnest` ist eine gleichwertige, etwas einfachere Wahl.

Seltene Nachrichten (`run`, `info`, `session`, `cmd`, …) brauchen `UPDATE`s und Zustandslogik. Sie werden im selben Batch, in derselben Transaktion und in Empfangsreihenfolge einzeln geschrieben; mengenmäßig zählen nur `data` und `tele`.

### I6. Commit: `synchronous_commit` bleibt an

| Variante | Tradeoff |
|---|---|
| **`on`** ✅ | Ein bestätigter Commit übersteht einen Absturz der DB. Mit Batches nur ein `fsync` pro Sekunde. |
| `off` für die Sitzung des Ingestors | Spart bei Einzel-Commits etwas (gemessen ~10 %), mit Batches nichts. Ein DB-Absturz verliert die letzten bis zu ~0,6 s (3 × `wal_writer_delay`), die der Ingestor aber schon bestätigt hat (I3). |

### I7. Validierung: Pydantic-Modelle unverändert

| Variante | Tradeoff |
|---|---|
| **`record_adapter.validate_json` aus `datenspec`** ✅ | Ein Modell als Vertrag für Firmware, SD-Importer und Ingestor. ~39 µs pro Nachricht (M1). |
| `orjson.loads` + `validate_python` | ~10 % schneller, zusätzliche Abhängigkeit; bei 0,16 % CPU-Anteil ohne Wirkung. |
| msgspec mit eigenen Structs | Deutlich schneller (schon das untypisierte Dekodieren braucht nur ~6 µs, M1), aber ein zweites Modell neben dem Vertrag. |
| Nicht validieren, nur auf Spalten abbilden | Spart ~39 µs. Fehler fallen erst als `CHECK`-Verletzung in der DB auf und reißen dann den ganzen Batch mit (siehe unten). |

### I8. Platzhalter: bekannte Schlüssel im Speicher

Damit die FKs (ADR 0001, B2) greifen, muss es zu jeder Zeile `devices`, `boots` und `runs` geben. Ein `SELECT` pro Nachricht wäre ein zusätzliches Statement mit den Fixkosten aus M2. Stattdessen merkt sich der Ingestor die bekannten `(device_id, boot_id, run_id)` in einem Set und legt Platzhalter nur beim ersten Auftreten an (`INSERT … ON CONFLICT DO NOTHING`), in derselben Transaktion wie der Batch. Nach einem Neustart ist das Set leer; die ersten Nachrichten jedes Picos lösen dann je ein `ON CONFLICT DO NOTHING` aus, das nichts ändert. Den Anker `boots.ts_anchor` liefert dasselbe `INSERT`, er wird nie überschrieben. Das Set wächst um einen Eintrag pro Messreihe.

### I9. Broker-Konfiguration

| Einstellung | Vorschlag | Begründung |
|---|---|---|
| `max_queued_messages` / `max_queued_bytes` | `0` / `536870912` (512 MiB) | Rückstau nach Bytes statt nach Anzahl begrenzen. 512 MiB sind ~380.000 Nachrichten: bei 30/s ~3,5 h, bei 3/s ~35 h Ausfall des Ingestors. Was darüber hinausgeht, liegt noch auf der SD-Karte. Der Broker hält die Warteschlange im RAM. |
| Persistenz | `persist_sqlite`-Plugin statt `persistence true` | Zustand spätestens nach 5 s auf Platte statt nach bis zu 30 min. |
| `max_inflight_messages` | Standard lassen oder ≥ `max_batch` | Wirkt für einen MQTT-v5-Ingestor nicht (I3), schützt aber, falls ein MQTT-3.1.1-Client die Bestätigung verzögert. |

Auf Ingestor-Seite: feste Client-ID, `clean_start=False` mit `SessionExpiryInterval` (z. B. 7 Tage) und `Receive Maximum` ≈ 2 × `max_batch`. Letzteres begrenzt auch den Speicher des Ingestors bei Rückstau: Beim Abbau von 18.000 Nachrichten wuchs er mit 65535 auf ~90 MB, weil der Broker alles auf einmal zustellte, mit 2000 nur auf ~76 MB bei gleicher Dauer (M3).

Eine Beispielkonfiguration liegt in [`benchmarks/mqtt_ingest/mosquitto/tuned.conf`](../../benchmarks/mqtt_ingest/mosquitto/tuned.conf). `infra/mosquitto/mosquitto.conf` ist in diesem Branch unverändert.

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
    W -- "1 Transaktion pro Batch<br/>COPY + ON CONFLICT" --> DB[(Rohdaten-DB)]
    W -- "PUBACK nach Commit" --> B
```

Writer-Schleife:

1. Erste Nachricht abwarten; dann alles mitnehmen, was in der Queue liegt; auf weitere höchstens bis 1 s nach der ersten warten, bis 1000 Nachrichten.
2. Jede Nachricht mit `datenspec` validieren und auf Zeilen abbilden. Unlesbare Nachrichten nur nach `raw_messages` mit `parse_error`.
3. In einer Transaktion: Platzhalter für neue Schlüssel, `COPY` nach `raw_messages`, `COPY` + `INSERT … ON CONFLICT DO NOTHING` für die Datentabellen, seltene Typen einzeln in Empfangsreihenfolge.
4. Commit, dann alle PUBACKs des Batches, dann Metriken.

**Fehlerbehandlung:**

- **DB nicht erreichbar:** neu verbinden mit Backoff, nichts bestätigen. Der Broker hält die Nachrichten; `Receive Maximum` begrenzt, wie viele im Ingestor auflaufen.
- **Eine Zeile verletzt eine Bedingung**, die Pydantic nicht prüft (z. B. ein FK): Der ganze Batch wird zurückgerollt. Dann den Batch halbieren bzw. einzeln schreiben, die fehlerhafte Nachricht nur in `raw_messages` mit Fehlervermerk ablegen und bestätigen. Sonst stellt der Broker sie nach jedem Neustart wieder zu, und der Ingestor hängt.
- **Beenden (SIGTERM):** keine neuen Nachrichten annehmen, laufenden Batch schreiben, bestätigen, `DISCONNECT`. Die Session bleibt dank `SessionExpiryInterval` erhalten.

**Metriken** (Prometheus): empfangene Nachrichten nach Typ, Parse-Fehler, Batchgröße, Dauer pro Batch, Länge der Queue, Alter der ältesten unbestätigten Nachricht.

## Folgen

- Latenz bis zur DB ~0,5 s (Median), höchstens ~1 s plus Schreibdauer. Für Grafana-Dashboards mit einigen Sekunden Aktualisierung unkritisch.
- Bei der Obergrenze von 30 Nachrichten/s ~4 % statt ~19 % eines Kerns für Ingestor und DB; Rückstau wird ~13× schneller abgebaut.
- Keine Nachricht ist bestätigt, die nicht in der DB steht. Nach einem Absturz des Ingestors kommen Wiederholungen mit DUP-Flag in `raw_messages`; die Datentabellen bleiben eindeutig.
- `infra/mosquitto/mosquitto.conf` muss angepasst werden (I9), sonst verliert der Broker bei einem Ausfall des Ingestors von mehr als ~33 s Daten (bei 30/s).
- **Nebenbefund:** `pyproject.toml` pinnt `datenspec` v0.1.0. Diese Version akzeptiert nur `v = 1` und würde jede Nachricht nach Schema v2 verwerfen. Vor der Umsetzung auf v0.3.0 (Schema v2, enthält auch `tag` und `session.variety` aus `docs/spec-aenderungen.md`) anheben.

## Offene Punkte

- Umsetzung in `src/pipeline/ingest_mqtt/` und `src/pipeline/common/` nach diesem Entwurf; die Benchmarks sind kein Produktivcode.
- `datenspec` auf v0.3.0 anheben, `schemas/v2/` und `docs/spec-aenderungen.md` nachziehen.
- `infra/mosquitto/mosquitto.conf` anpassen (I9) und die Größe der Warteschlange gegen den RAM des Hosts festlegen.
- Nach der ersten echten Messreihe auf dem Pipeline-Host nachmessen (`benchmarks/mqtt_ingest/`).
- Run-Timeout (`aborted`) als periodische Aufgabe im Ingestor ausarbeiten.
