# ADR 0001: Architektur der Rohdaten-Datenbank

Stand: 2026-09-29
Status: angenommen (Chunk-Intervall offen)

Grundlage ist [`docs/architecture.md`](../architecture.md). Dieses Dokument legt die Struktur der Rohdaten-DB (PostgreSQL + TimescaleDB) fest. Es enthält pro Entscheidung die gewählte Variante, die verworfenen Alternativen und die Tradeoffs.

Die Spalten aller Tabellen stehen in [ADR 0002](0002-rohdaten-db-spalten.md). Beim Abgleich mit dem Nachrichtenschema `schemas/v1/` wurden einige Punkte dieses Dokuments angepasst; sie sind mit **(angepasst durch ADR 0002)** markiert.

## Überblick

| Bereich | Entscheidung |
|---|---|
| Messwerte | wide, eine Spalte pro Messgröße; TCS3448-Messungen in der Untertabelle `tcs_captures` (angepasst durch ADR 0002) |
| Tabellenaufteilung | eine Tabelle pro Nachrichtentyp |
| Quellen | MQTT und SD gemeinsam, Spalte `source` |
| Original-Nachrichten | eigene Hypertable `raw_messages` für MQTT und SD |
| `seq` | pro Typ: Messwerte pro Messreihe, alle anderen gezählten Typen pro Boot |
| Status Messreihe | getrennte Felder + Historie `run_events` |
| Referenzen | Fremdschlüssel auf `runs`, Platzhalter für unbekannte Messreihen |
| Wertelisten | `text` + `CHECK` |
| Metadaten | `sessions`, `run_tags`, `annotations` in der Rohdaten-DB, angelegt über MQTT |
| `devices` | automatisch beim ersten Kontakt, `last_seen` als View |
| Zeitstempel | `ts_device` (beste bekannte Zeit) + `ts_device_reported` + `ts_quality` |
| Zeitkorrektur | Modell in der Ergebnis-DB aus `tele.ntp`, Kopie in `clock_corrections`, View in der Rohdaten-DB |
| TimescaleDB | vorerst keine Kompression, keine Continuous Aggregates |
| Aufbewahrung | alles dauerhaft, auch `raw_messages` |
| Migrationen | eigenes Skript + nummerierte SQL-Dateien |
| Rollen | getrennte Rollen, Unveränderlichkeit über Rechte erzwungen |

### Tabellen

| Tabelle | Art | Inhalt |
|---|---|---|
| `raw_messages` | Hypertable (`ts_received`) | jede empfangene Nachricht/Zeile im Original |
| `measurements` | Hypertable (`ts_device`) | Messzyklus: DHT22, DS18B20 |
| `tcs_captures` | Hypertable (`ts_device`) | TCS3448, eine Zeile pro Messung |
| `telemetry` | Hypertable (`ts_device`) | Gesundheits-Snapshot inkl. NTP-Status |
| `alerts` | normal | Alarmwechsel vom Pico |
| `errors` | normal | Fehler aus Firmware-Modulen |
| `logs` | normal | Log-Meldungen der Picos |
| `commands`, `command_acks` | normal | Befehle und Acks |
| `devices` | normal | Picos |
| `boots` | normal | Konfiguration pro Boot aus `info` |
| `runs` | normal | Messreihen |
| `run_events` | normal | Statushistorie der Messreihen |
| `sessions` | normal | gemeinsam gestartete Messreihen, Versuchsbeschreibung |
| `run_tags` | normal | Key/Value-Tags pro Messreihe |
| `annotations` | normal | zeitgestempelte Notizen |
| `imports` | normal | importierte SD-Dateien |
| `clock_corrections` | normal | Kopie der Korrekturparameter aus der Ergebnis-DB |

---

## A. Grundstruktur

### A1. Speicherung der Messwerte: wide

Jede Messgröße ist eine eigene typisierte Spalte in `measurements`.

| Variante | Tradeoff |
|---|---|
| **Wide, feste Spalten** ✅ | Am schnellsten, typsicher, einfache SQL-/Grafana-Abfragen, gute Kompression. Jede Sensoränderung braucht eine Migration. |
| Hybrid: Kopf + JSONB | Neue Sensoren ohne Migration. Schwächere Kompression, Casts in jeder Abfrage, keine Typprüfung in der DB. |
| Long/narrow (eine Zeile pro Wert) | Generisch, komprimiert gut. n-fache Zeilenzahl, Pivot für pandas nötig. |

**Folge:** Das Sensor-Setup ist Teil des Schemas. Änderungen daran sind Migrationen.

**(angepasst durch ADR 0002)** Der TCS3448 liefert pro Messzyklus eine Liste von Messungen in konfigurierbarer Reihenfolge. Diese Messungen stehen in der Untertabelle `tcs_captures` (eine Zeile pro Messung, jede für sich wide), nicht als Spalten in `measurements`.

### A2. Tabellenaufteilung: eine Tabelle pro Typ

| Variante | Tradeoff |
|---|---|
| **Eine Tabelle pro Typ** ✅ | Typisierte Spalten mit `NOT NULL`/`CHECK`/FK, einfaches SQL für Grafana und Zeitkorrektur. Mehr Tabellen, Kopfspalten wiederholen sich, pro Typ ein Mapping im Parser. |
| `measurements` + `events` (JSONB) | Weniger DDL. Telemetrie und Sync, die regelmäßig abgefragt werden, nur per JSON-Extraktion; Tippfehler liefern still `NULL`; `events` überschneidet sich mit `raw_messages`. |
| Eine Event-Hypertable | Entspricht 1:1 dem JSONL. Widerspricht A1, Typisierung erst beim Lesen, fast Duplikat von `raw_messages`. |

**Begründung:** Der Parser muss wegen `schemas/v1/` ohnehin jeden Typ einzeln validieren. Der Mehraufwand von Option 1 ist also nur das Schreiben in verschiedene Tabellen, der Gewinn sind dauerhaft einfachere Abfragen. Für die Thesis wiegt der laufende Aufwand (Auswertung, Dashboards) schwerer als der einmalige.

### A3. MQTT und SD: gemeinsame Tabellen mit `source`

| Variante | Tradeoff |
|---|---|
| **Gemeinsam + `source`** ✅ | Ein Schreibpfad, Abgleich MQTT ↔ SD als Self-Join, `source` ist Teil des Unique-Keys. |
| Getrennte Tabellen | Physisch klar getrennt. Doppeltes Schema, jede gemeinsame Abfrage braucht `UNION`. |

### A4. Original-Nachrichten: eigene Tabelle `raw_messages`

| Variante | Tradeoff |
|---|---|
| **Eigene Tabelle** ✅ | Sauberes Eingangsprotokoll, getrennt von den geparsten Daten; jederzeit neu parsbar; Parser-Fehler nachweisbar. |
| JSONB-Spalte in jeder Datentabelle | Original direkt an der Zeile. 2–3× Speicher in den Haupttabellen, fehlerhafte Nachrichten haben keinen Platz. |
| Nicht speichern | Kein Mehrspeicher. MQTT-Originale gehen nach dem Parsen verloren. |

**Ausgestaltung (siehe auch B6):**
- enthält MQTT-Nachrichten **und** SD-Zeilen
- speichert **jeden Empfang**, auch QoS-1-Duplikate, damit sich Duplikatraten messen lassen
- Zeitspalte ist `ts_received`, weil fehlerhafte Nachrichten kein lesbares `ts_device` haben
- Parse-Fehler als Spalte `parse_error`; eine separate Fehlertabelle entfällt
- SD-Zeilen tragen `import_id` → `imports`

---

## Sequenznummern (`seq`)

`seq` zählt **pro Typ**, der Scope hängt davon ab, ob der Typ außerhalb von Messreihen vorkommt.

| Typ | Scope | Unique-Key |
|---|---|---|
| `measurement` | pro Messreihe | `(device_id, run_id, seq, source, ts_device)` |
| `telemetry`, `alert`, `err`, `log` | pro Boot | `(device_id, boot_id, seq, source, ts_device)`, `run_id` optional |
| `info` | – | landet in `boots`, Schlüssel `(device_id, boot_id)` |
| `run_start` / `run_end` | kein `seq` | landet in `runs`, Schlüssel `(device_id, run_id)` |
| `cmd` / `ack` | kein `seq` | Schlüssel `cmd_id` |

| Variante | Tradeoff |
|---|---|
| **Pro Typ** ✅ | Verlust pro Typ direkt prüfbar (`max − min + 1 − count`), Eindeutigkeit pro Tabelle von der DB erzwungen, Typen mit nur einem Übertragungsweg (`cmd`/`ack` nur MQTT) erzeugen keine Scheinlücken. Keine exakte Gesamtreihenfolge aller Ereignisse, nur über `uptime_ms`. |
| Gemeinsamer Zähler | Exakte Reihenfolge aller Ereignisse. Lückenprüfung nur per `UNION` über alle Tabellen, Scheinlücken bei Typen ohne SD-Weg, keine tabellenübergreifende Eindeutigkeit in Postgres. |
| Beides (`seq` + `type_seq`) | Vorteile beider. Ein Feld mehr pro Nachricht. |

**Folgen:**
- Die Scope-Regel muss im Nachrichtenschema eindeutig dokumentiert sein, damit die Firmware den richtigen Zähler zurücksetzt. Das Schema `v1` nutzt noch einen gemeinsamen Zähler pro Boot und wird angepasst (ADR 0002).
- `ref_seq` in `alert` zeigt immer auf einen `data`-Datensatz und bleibt damit eindeutig.
- Ein Neustart beendet eine laufende Messreihe, weil `run_id` aus `boot_id` abgeleitet ist. Nach dem Reboot beginnt eine neue Messreihe mit `seq = 1`.

---

## B. Metadaten

### B1. Status der Messreihe: getrennte Felder + Historie

`runs` enthält:
- `state`: `running` / `finished` / `aborted`
- `end_reason`: `duration` / `manual` / `error` / `aborted`
- `sd_imported_at`

Jede Statusänderung wird in `run_events` mit Zeitpunkt, altem/neuem Zustand und Auslöser festgehalten. **Ob eine Messreihe ausgewertet ist, steht nur in der Ergebnis-DB.**

| Variante | Tradeoff |
|---|---|
| **Getrennte Felder + Historie** ✅ | Bildet unabhängige Dimensionen korrekt ab (Ende vs. Verarbeitungsstand), vollständig nachvollziehbar, hält Prinzip 4 ein. Eine Tabelle mehr; die Auswertung muss „beendet, aber noch nicht ausgewertet“ über zwei DBs in Python ermitteln. |
| Getrennte Felder ohne Historie | Schlanker, verliert den Verlauf. |
| Ein Statusfeld (bisherige Doku) | Einfach. Kann „ausgewertet, aber SD offen“ nicht darstellen; die Auswertung müsste in die Rohdaten-DB schreiben. |

### B2. Fremdschlüssel auf `runs` mit Platzhaltern

Die Datentabellen verweisen per FK auf `runs (device_id, run_id)`. Trifft eine unbekannte `run_id` ein (z. B. `run_start` per MQTT verloren), legt der Ingestor eine Platzhalter-Messreihe an; ein späteres `run_start` (etwa von SD) ergänzt sie.

| Variante | Tradeoff |
|---|---|
| **FK + Platzhalter** ✅ | Konsistenz von der DB garantiert. Etwas mehr Logik im Ingest. |
| Kein FK | Daten kommen immer an. Verwaiste Zeilen nur per Abfrage auffindbar. |

Bei `telemetry`, `alerts`, `errors`, `logs` ist `run_id` optional; der FK greift nur, wenn `run_id` gesetzt ist. Performance ist bei ≤ 10 Hz kein Argument.

### B3. Sessions, Tags und Annotationen

- **`sessions`**: gemeinsam gestartete Messreihen, mit Beschreibung, Aufbau, Notizen; `runs.session_id` verweist darauf
- **`run_tags`**: Key/Value-Paare pro Messreihe (n : m), z. B. `distance=5m`, `firmware=v2`
- **`annotations`**: zeitgestempelte Notizen mit optionalem Bezug auf Pico, Messreihe oder Session; Grafana zeigt sie als Markierungen in Zeitreihen

| Teilfrage | Gewählt | Verworfen und warum |
|---|---|---|
| Gruppierung | `sessions` + Tags | Nur Spalte (kein Ort für Beschreibungen); Experiment → Session → Run (zu starr, wenn eine Messreihe zu mehreren Fragestellungen gehört) |
| Notizen | zeitgestempelte `annotations` | Nur Freitextfeld (kein Zeitbezug, keine Grafana-Markierungen) |
| Speicherort | Rohdaten-DB | Ergebnis-DB (kein FK, zwei Datasources nötig); YAML im Repo (versioniert, aber keine Live-Annotationen, keine Joins) |

**Tradeoff:** Die Rohdaten-DB enthält damit auch von Menschen erfasste Daten. Dafür sind FKs und direkte Joins in Grafana möglich. Tags brauchen Disziplin bei der Benennung der Schlüssel.

**Schreibweg:** Die Laptop-CLI legt Sessions und Annotationen **über MQTT** an, der Ingestor schreibt sie.

| Variante | Tradeoff |
|---|---|
| **Über MQTT** ✅ | Ein Schreibweg, keine DB-Zugangsdaten auf dem Laptop, alles steht auch in `raw_messages`. Zusätzliche Nachrichtentypen im Schema nötig. |
| CLI direkt in die DB | Einfacher. Dritter Schreiber, Laptop braucht DB-Zugang. |

### B4. Wertelisten: `text` + `CHECK`

Gilt für `state`, `end_reason`, `source`, Log-`level`, `ts_quality`, `alert_id`, `sev` usw.

| Variante | Tradeoff |
|---|---|
| **`text` + `CHECK`** ✅ | Per Migration leicht änderbar, problemlos in Grafana und pandas. |
| Postgres-`ENUM` | Typsicher und kompakt. Werte schwer zu entfernen oder umzubenennen. |
| Lookup-Tabellen | Am flexibelsten, Beschreibungen möglich. Mehr Joins, für wenige Werte übertrieben. |

### B5. `devices`: automatisch, `last_seen` als View

- Der Ingestor legt einen Pico beim ersten Kontakt an; Hardware-Revision und Notizen werden von Hand nachgetragen.
- `last_seen` ist eine View (`max(ts_received)`), keine Spalte.
- Der lesbare Name kommt aus `info.sys.device_name` und steht in `boots`. **(angepasst durch ADR 0002)**
- Firmware-Version und Sensor-Konfiguration gehören zum Boot und stehen in `boots` (aus `info`), nicht in `devices` und nicht in `runs`. **(angepasst durch ADR 0002)**

| Variante | Tradeoff |
|---|---|
| **Automatisch + View** ✅ | Keine Datenverluste, nichts wird ständig aktualisiert. Auch falsch konfigurierte Picos erscheinen in der Tabelle. |
| Automatisch + Spalte `last_seen` | Einfacher zu lesen. Dauer-`UPDATE` auf einer sonst statischen Tabelle. |
| Vorab registriert | Nur bekannte Geräte. Ein vergessener Eintrag kostet Daten; passt nicht zu B2. |

### B6. `imports`

Eine Zeile pro SD-Datei: Hash, Dateiname, Archivpfad, Zeitpunkt, `device_id`/`run_id`, Status (`complete` / `incomplete` / `failed`), Zeilenzahlen (gesamt, ok, fehlerhaft, Duplikat).

**Keine `import_id` in den Datentabellen**, stattdessen in `raw_messages`.

| Variante | Tradeoff |
|---|---|
| **`import_id` nur in `raw_messages`** ✅ | Datentabellen bleiben schlank; Rückverfolgung Zeile → Datei über `raw_messages`. Ein Join mehr für diese Frage. |
| `import_id` in den Datentabellen | Direkte Rückverfolgung. Spalte ist für alle MQTT-Zeilen `NULL`. |
| Keine Verknüpfung | Zuordnung nur über `(device_id, run_id, source)`; bricht bei mehreren Dateien pro Messreihe. |

---

## C. Zeit

### C1. Zeitauflösung auf dem Pico

Eingesetzt wird der Raspberry Pi Pico 2, der Zeitstempel in ms-Auflösung liefern kann. Das Schema `v1` überträgt `ts` aber in ganzen Sekunden; ms-Auflösung hat nur `up`. Die ms-genaue Zeit ergibt sich deshalb erst aus dem Korrekturmodell (C3). **(angepasst durch ADR 0002)** `uptime_ms` darf nicht überlaufen; falls die verwendete Zeitquelle (z. B. `time.ticks_ms()` in MicroPython) periodisch umbricht, führt die Firmware einen eigenen, fortlaufenden Zähler.

### C2. Unsynchronisierte Zeitstempel: geschätzte Zeit

Messreihen ohne erfolgreiche Synchronisation sind erlaubt. Die Datentabellen enthalten:

| Spalte | Bedeutung |
|---|---|
| `ts_device` | beste bekannte Zeit, Zeitspalte der Hypertable |
| `ts_device_reported` | vom Pico gemeldeter Originalwert |
| `ts_quality` | `synced` / `estimated` |

Die Schätzung beim Ingest ist bewusst einfach: `ts_received` (MQTT) bzw. Import-Zeitpunkt (SD), jeweils zurückgerechnet über `uptime_ms`. Bessere Schätzungen liefert das Korrekturmodell (C3). `ts_quality` ist `synced`, wenn der Pico `ts` gesetzt hat.

| Variante | Tradeoff |
|---|---|
| **Geschätzte Zeit + Original + Qualität, einfache Schätzung** ✅ | Messen auch ohne NTP möglich; Original bleibt erhalten; unplausible Zeiten landen nicht in Chunks von 1970. Die Schätzung für reine SD-Messreihen ist grob (Import kann Tage später sein), bis das Korrekturmodell greift. |
| Anker-Kette beim Ingest (Sync → MQTT → Import) | Bessere Schätzung sofort. Deutlich mehr Logik im Ingest, doppelt zum Korrekturmodell. |
| Nur nach Sync messen | Einfach und sauber. Ohne NTP-Server keine Messung. |
| Zeitspalte `ts_received` | Immer plausibel. Bei SD-Daten Import-Zeitpunkt statt Messzeit, Zeitfilter ineffizient. |

**Folge:** Die Doku (§4.2) sah bisher „Start mit Flag unsynchronisiert“ vor. Das Flag ist jetzt `ts_quality`.

### C3. Korrigierte Zeit: Modell in der Ergebnis-DB, Kopie + View in der Rohdaten-DB

- Die Auswertung berechnet pro Abschnitt zwischen zwei Synchronisationen den Versatz C (`Wall-Clock = up + C`) und ggf. den Drift und speichert sie versioniert (`analysis_version`) in der Ergebnis-DB. **(angepasst durch ADR 0002)**
  - Das Schema hat keinen eigenen Sync-Typ; die Abschnittsgrenzen liefert `tele.ntp.last_up`, den Drift `tele.ntp.last_corr`. Eine Tabelle `sync_events` entfällt.
  - C wird aus den Datensätzen eingegrenzt: `ts − up ≤ C < ts + 1 − up`.
- Sie schreibt die Parameter zusätzlich in `clock_corrections` der Rohdaten-DB.
- Eine View in der Rohdaten-DB wendet die jeweils neueste Korrektur an (`up + C`, ggf. mit Drift), damit Grafana korrigierte, ms-genaue Zeit anzeigen kann.
- `ts_device` wird nie überschrieben.

| Variante | Tradeoff |
|---|---|
| **Modell in Ergebnis-DB + Kopie + View** ✅ | Rohdaten bleiben unverändert; Korrekturmethoden versioniert und vergleichbar; Grafana sieht korrigierte Zeit; einfach und schnell. **Dokumentierte Ausnahme von Prinzip 4:** Die Auswertung schreibt genau eine Tabelle der Rohdaten-DB. |
| Wie oben, View über `postgres_fdw` | Keine Kopie, Prinzip 4 bleibt unverletzt. DBs gekoppelt, View langsamer, mehr Infrastruktur. |
| Grafana-Variable pro Messreihe | Keine Kopplung. Nur für eine Messreihe gleichzeitig, umständlich. |
| Spalte `ts_corrected` + `UPDATE` (bisherige Doku) | Einfach abzufragen. Verletzt Unveränderlichkeit, überschreibt ältere Korrekturen. |

---

## D. TimescaleDB

### D1. Chunk-Intervall: **offen**

Randbedingungen: 1–3 Picos gleichzeitig, eine Messreihe dauert höchstens einen Tag. Eine Messreihe liegt damit bei jedem Intervall ≥ 1 Tag in höchstens zwei Chunks. Die Auswertung sollte neben `device_id`/`run_id` auch den Zeitraum aus `runs` filtern, damit nur diese Chunks gelesen werden.

Grobe Schätzung bei 3 Picos:

| Tabelle | pro Tag | 7-Tage-Chunk | 1-Tag-Chunk |
|---|---|---|---|
| `measurements` | ~270 MB | ~1,9 GB | ~270 MB |
| `raw_messages` | ~600–800 MB | ~4–5 GB | ~700 MB |
| `telemetry` | wenige MB | unkritisch | unnötig klein |

Faustregel: Ein Chunk samt Indizes sollte in etwa 25 % des RAM passen. Kandidaten: `measurements` 7 Tage (≥ 8 GB RAM) oder 1 Tag, `raw_messages` 1 Tag, `telemetry` 30 Tage. Das Intervall lässt sich später ändern und gilt dann für neue Chunks. Nach der ersten echten Messreihe nachmessen.

### D2. Kompression: vorerst nicht

| Variante | Tradeoff |
|---|---|
| **Vorerst nicht** ✅ | SD-Importe und Korrekturen treffen nie komprimierte Chunks; keine Konfiguration nötig. Mehr Speicher; muss bei Bedarf nachgerüstet werden. |
| Nach 7 / 14 / 30 Tagen | Spart Platz. Späte SD-Importe in komprimierte Chunks sind langsamer. |

Bei späterer Aktivierung: `segmentby (device_id, run_id, source)` für `measurements`, `device_id` für `telemetry`.

### D3. Continuous Aggregates: vorerst nicht

Messreihen dauern höchstens einen Tag, `time_bucket` direkt auf der Hypertable reicht voraussichtlich. Nachrüsten, falls Flotten- oder Langzeit-Dashboards zu langsam werden.

### D4. Aufbewahrung: alles dauerhaft

Auch `raw_messages` wird nie gelöscht, damit jederzeit neu geparst werden kann. Tradeoff: der größte Speicherverbraucher wächst unbegrenzt; bei Bedarf ist eine Retention-Policy nachrüstbar (SD-Originale liegen zusätzlich im Dateiarchiv).

---

## E. Betrieb

### E1. Migrationen: eigenes Skript

Nummerierte SQL-Dateien in `db/raw/migrations/` (`001_…sql`, …), angewendet von einem kleinen Python-Skript, das den Stand in `schema_migrations` führt. In Compose läuft ein einmaliger Service `migrate`; die Pipeline-Services starten erst nach dessen Erfolg (`service_completed_successfully`).

| Variante | Tradeoff |
|---|---|
| **Eigenes Skript** ✅ | Keine Abhängigkeit, volle Kontrolle, in der Thesis gut erklärbar. Prüfsummen, Sperren und ggf. Rollback selbst bauen. |
| dbmate | Fertig, reines SQL mit up/down, Docker-Image. Zusätzliches Werkzeug außerhalb von Python. |
| yoyo-migrations | Python-Paket, reines SQL. Weniger verbreitet. |
| Alembic | Python-Standard. Autogenerierung kennt Hypertables/Views/CHECKs nur teilweise; lohnt nur mit SQLAlchemy-ORM. |

`docker-entrypoint-initdb.d` ist kein Ersatz, es läuft nur auf ein leeres Volume.

### E2. Rollen und Rechte: Unveränderlichkeit von der DB erzwungen

| Rolle | Rechte |
|---|---|
| `migrator` | Owner aller Objekte, DDL; manuelle Korrekturen |
| `ingestor` | `INSERT` + `SELECT` auf Datentabellen und `raw_messages`; `INSERT`/`UPDATE` auf `runs`, `run_events`, `devices`, `imports`, `sessions`, `run_tags`, `annotations`, `commands` |
| `evaluator` | `SELECT` überall; Schreibrecht nur auf `clock_corrections` |
| `grafana_ro` | nur `SELECT` |

| Variante | Tradeoff |
|---|---|
| **Getrennte Rollen + Rechte-Schutz** ✅ | Prinzip 3 wird von der DB garantiert; Grafana kann nichts verändern. Fehlerhafte Importe lassen sich nur manuell mit `migrator` bereinigen (gewollt). |
| Getrennte Rollen ohne feingranularen Schutz | Weniger Konfiguration. Unveränderlichkeit nur per Konvention. |
| Ein Nutzer (bisheriger Stand) | Einfach. Grafana-Nutzer könnten per SQL-Editor Tabellen löschen. |

Rollen legt die erste Migration an, Passwörter kommen aus `.env`; `compose.yaml` muss dafür pro Dienst eigene Zugangsdaten erhalten.

---

## Offene Punkte

- Chunk-Intervalle festlegen (D1), abhängig vom RAM des Hosts
- Nachrichtenschema `v1` anpassen: siehe [ADR 0002, Nötige Schemaänderungen](0002-rohdaten-db-spalten.md#nötige-schemaänderungen), dazu Topic-Namen für `session`/`annotation` und fortlaufendes `uptime_ms` (C1)
- `compose.yaml`: Service `migrate`, getrennte DB-Zugangsdaten pro Dienst

[`docs/architecture.md`](../architecture.md) ist an ADR 0001 und ADR 0002 angeglichen.
