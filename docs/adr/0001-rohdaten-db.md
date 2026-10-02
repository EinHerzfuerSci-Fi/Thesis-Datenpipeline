# ADR 0001: Architektur der Rohdaten-Datenbank

Stand: 2026-10-02
Status: angenommen

Grundlage ist [`docs/architecture.md`](../architecture.md). Dieses Dokument legt die Struktur der Rohdaten-DB (PostgreSQL + TimescaleDB) fest. Es enthält pro Entscheidung die gewählte Variante, die verworfenen Alternativen und die Tradeoffs.

Die Spalten aller Tabellen stehen in [ADR 0002](0002-rohdaten-db-spalten.md). Beim Abgleich mit dem Nachrichtenschema (`schemas/v1/`, inzwischen `v2`) wurden einige Punkte dieses Dokuments angepasst; sie sind mit **(angepasst durch ADR 0002)** markiert. Punkte, die sich durch den Ingest als ELT ([ADR 0003](0003-ingest-elt.md)) ändern, sind mit **(angepasst durch ADR 0003)** markiert, Punkte aus dem Logging-Konzept ([ADR 0004](0004-logging.md)) mit **(angepasst durch ADR 0004)**.

## Überblick

| Bereich | Entscheidung |
|---|---|
| Messwerte | wide, eine Spalte pro Messgröße; TCS3448-Messungen in der Untertabelle `tcs_captures` (angepasst durch ADR 0002) |
| Tabellenaufteilung | eine Tabelle pro Nachrichtentyp |
| Quellen | MQTT und SD gemeinsam, Spalte `source` |
| Original-Nachrichten | eigene Hypertable `raw_messages` für MQTT und SD |
| Ingest | ELT: Ingest-Dienste landen Originale an, `processor` schreibt Daten- und Metatabellen, Verarbeitungsstand in `raw_processing` (ADR 0003) |
| `seq` | pro Typ: Messwerte pro Messreihe, alle anderen gezählten Typen pro Boot |
| Status Messreihe | getrennte Felder + Historie `run_events`; `aborted`/`overdue` per View berechnet (ADR 0003) |
| Referenzen | Fremdschlüssel auf `runs`, Platzhalter für unbekannte Messreihen |
| Wertelisten | `text` + `CHECK` |
| Metadaten | `sessions`, `run_tags`, `annotations` in der Rohdaten-DB, angelegt über MQTT |
| `devices` | automatisch beim ersten Kontakt, `last_seen` als View |
| Zeitstempel | `ts_device` (beste bekannte Zeit) + `ts_device_reported` + `ts_quality` |
| Zeitkorrektur | Modell in der Ergebnis-DB aus `tele.ntp`, Kopie in `clock_corrections`, View in der Rohdaten-DB |
| TimescaleDB | Chunks 1 Tag (`telemetry` 30 Tage), vorerst keine Kompression, keine Continuous Aggregates |
| Aufbewahrung | alles dauerhaft, auch `raw_messages` |
| Migrationen | eigenes Skript + nummerierte SQL-Dateien |
| Rollen | getrennte Rollen, Unveränderlichkeit über Rechte erzwungen |

### Tabellen

| Tabelle | Art | Inhalt |
|---|---|---|
| `raw_messages` | Hypertable (`ts_received`) | jede empfangene Nachricht/Zeile im Original |
| `raw_processing` | Hypertable (`ts_received`) | Verarbeitungsstand pro Nachricht (ADR 0003) |
| `measurements` | Hypertable (`ts_device`) | Messzyklus: DHT22, DS18B20 |
| `tcs_captures` | Hypertable (`ts_device`) | TCS3448, eine Zeile pro Messung |
| `telemetry` | Hypertable (`ts_device`) | Gesundheits-Snapshot inkl. NTP-Status |
| `alerts` | normal | Alarmwechsel vom Pico |
| `errors` | normal | Fehler aus Firmware-Modulen |
| `logs` | normal | Log-Meldungen der Picos |
| `commands`, `command_acks` | normal | Befehle und Acks |
| `devices` | normal | Picos |
| `device_status` | normal | Verlauf online/offline (Last Will) |
| `boots` | normal | Konfiguration pro Boot aus `info` |
| `runs` | normal | Messreihen |
| `run_events` | normal | Statushistorie der Messreihen |
| `sessions` | normal | gemeinsam gestartete Messreihen mit Titel |
| `run_tags` | normal | Historie der Key/Value-Tags pro Messreihe |
| `annotations` | normal | zeitgestempelte Notizen |
| `imports` | normal | importierte SD-Dateien |
| `ingest_events` | normal | Start/Stopp und Verbindungen des MQTT-Ingests zum Broker (ADR 0004) |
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
- **(angepasst durch ADR 0003)** Keine Spalte `parse_error` mehr: Geparst wird erst in `processor`, das Ergebnis jeder Nachricht steht in `raw_processing`. `raw_messages` hat stattdessen `decode_note`, den Vermerk der Ingest-Dienste über ersetzte oder entfernte ungültige Bytes
- SD-Zeilen tragen `import_id` → `imports`

---

## Sequenznummern (`seq`)

`seq` zählt **pro Typ**, der Scope hängt davon ab, ob der Typ außerhalb von Messreihen vorkommt.

| Typ | Scope | Unique-Key |
|---|---|---|
| `data` | pro Messreihe, ab 0 | `(device_id, run_id, seq, source, ts_device)` |
| `tele` | pro Boot | `(device_id, boot_id, seq, source, ts_device)` (Hypertable), `run_id` optional |
| `alert`, `err`, `log`, `ack` | pro Boot | `(device_id, boot_id, seq, source)` (normale Tabellen, ohne `ts_device`), `run_id` optional |
| `info` | pro Boot | landet in `boots`, Schlüssel `(device_id, boot_id)` |
| `run` (`ev: start/end`) | pro Boot | landet in `runs`, Schlüssel `(device_id, run_id)`; `seq` als `seq_start`/`seq_end` |
| `cmd`, `session`, `annotation` (vom Laptop) | kein `seq` | Schlüssel `id` (UUID) |

**(angepasst durch ADR 0002)** Umgesetzt in Schema `v2`: Unique-Key `(dev, run, seq)` für `data`, `(dev, boot, k, seq)` sonst.

| Variante | Tradeoff |
|---|---|
| **Pro Typ** ✅ | Verlust pro Typ direkt prüfbar (`max − min + 1 − count`), Eindeutigkeit pro Tabelle von der DB erzwungen, Typen mit nur einem Übertragungsweg (`cmd`/`ack` nur MQTT) erzeugen keine Scheinlücken. Keine exakte Gesamtreihenfolge aller Ereignisse, nur über `uptime_ms`. |
| Gemeinsamer Zähler | Exakte Reihenfolge aller Ereignisse. Lückenprüfung nur per `UNION` über alle Tabellen, Scheinlücken bei Typen ohne SD-Weg, keine tabellenübergreifende Eindeutigkeit in Postgres. |
| Beides (`seq` + `type_seq`) | Vorteile beider. Ein Feld mehr pro Nachricht. |

**Folgen:**
- Die Scope-Regel ist im Nachrichtenschema `v2` dokumentiert, damit die Firmware den richtigen Zähler zurücksetzt.
- `ref_seq` in `alert` zeigt immer auf einen `data`-Datensatz der Messreihe aus `run` und bleibt damit eindeutig.
- `run` ist ein Zähler im Flash, pro Gerät eindeutig. Ein Neustart beendet eine laufende Messreihe; sie hat dann keinen Ende-Datensatz und wird von der Pipeline auf `aborted` gesetzt (**angepasst durch ADR 0003:** nicht gespeichert, sondern von der View `runs_current` berechnet; der neuere Boot ist der Beleg). Nach dem Reboot beginnt jede neue Messreihe mit `seq = 0`.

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

**(angepasst durch ADR 0002)** `state` und `end_reason` werden per `CHECK` konsistent gehalten. Eine Messreihe, die auf `aborted` gesetzt wurde und deren Ende später doch ankommt (z. B. per SD-Import), wird auf `finished` korrigiert; `run_events` behält den Zwischenstand.

**(angepasst durch ADR 0003)** `aborted` wird nicht mehr gespeichert: `state` ist nur `running`/`finished`, `end_reason` nur `duration`/`manual`/`error`. Die View `runs_current` berechnet `effective_state`: `aborted`, wenn es vom selben Pico einen neueren Boot oder eine neuere Messreihe gibt, `overdue`, wenn `created_at` + geplante Dauer + 20 min überschritten sind. Ein spätes Ende ist damit einfach `running` → `finished`; Auslöser `timeout` und `manual` in `run_events` entfallen ([ADR 0003, G](0003-ingest-elt.md#g-ende-einer-messreihe-aborted-und-overdue-berechnet)).

### B2. Fremdschlüssel auf `runs` mit Platzhaltern

Die Datentabellen verweisen per FK auf `runs (device_id, run_id)`. Trifft eine unbekannte `run_id` ein (z. B. der `run`-Start per MQTT verloren), legt der Ingestor eine Platzhalter-Messreihe an; ein späterer Start-Datensatz (etwa von SD) ergänzt sie. **(angepasst durch ADR 0003)** Platzhalter legt `processor` an, nicht mehr die Ingest-Dienste.

**(angepasst durch ADR 0002)** Dasselbe Muster gilt für `boots` (bis `info` eintrifft) und `sessions` (bis die `session`-Nachricht eintrifft). Die FKs werden sofort geprüft, nicht `DEFERRABLE`.

| Variante | Tradeoff |
|---|---|
| **FK + Platzhalter** ✅ | Konsistenz von der DB garantiert. Etwas mehr Logik im Ingest. |
| Kein FK | Daten kommen immer an. Verwaiste Zeilen nur per Abfrage auffindbar. |

Bei `telemetry`, `alerts`, `errors`, `logs` ist `run_id` optional; der FK greift nur, wenn `run_id` gesetzt ist. Performance ist bei ≤ 10 Hz kein Argument.

### B3. Sessions, Tags und Annotationen

- **`sessions`**: gemeinsam gestartete Messreihen mit Titel; `runs.session_id` verweist darauf. **(angepasst durch ADR 0002)** Beschreibung, Aufbau und Urheber werden nicht gespeichert.
- **`run_tags`**: Key/Value-Paare pro Messreihe (n : m), z. B. `distance=5m`, `firmware=v2`. **(angepasst durch ADR 0002)** Die CLI sendet sie als eigenen Nachrichtentyp `tag`; die Tabelle ist eine Historie (aktueller Wert per View, `value = null` löscht), ohne FK auf `runs`.
- **`annotations`**: zeitgestempelte Notizen mit optionalem Bezug auf Pico, Messreihe oder Session; Grafana zeigt sie als Markierungen in Zeitreihen

| Teilfrage | Gewählt | Verworfen und warum |
|---|---|---|
| Gruppierung | `sessions` + Tags | Nur Spalte (kein Ort für Beschreibungen); Experiment → Session → Run (zu starr, wenn eine Messreihe zu mehreren Fragestellungen gehört) |
| Notizen | zeitgestempelte `annotations` | Nur Freitextfeld (kein Zeitbezug, keine Grafana-Markierungen) |
| Speicherort | Rohdaten-DB | Ergebnis-DB (kein FK, zwei Datasources nötig); YAML im Repo (versioniert, aber keine Live-Annotationen, keine Joins) |

**Tradeoff:** Die Rohdaten-DB enthält damit auch von Menschen erfasste Daten. Dafür sind FKs und direkte Joins in Grafana möglich. Tags brauchen Disziplin bei der Benennung der Schlüssel.

**Schreibweg:** Die Laptop-CLI legt Sessions und Annotationen **über MQTT** an, der Ingestor schreibt sie. **(angepasst durch ADR 0003)** Der MQTT-Ingest landet sie in `raw_messages` an, `processor` schreibt sie in die Tabellen.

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

- Der Ingestor legt einen Pico beim ersten Kontakt an; Hardware-Revision und Notizen werden von Hand nachgetragen. **(angepasst durch ADR 0003)** Angelegt wird er von `processor`. Hardware-Revision und Notizen stehen in der eigenen Tabelle `device_notes`, damit sie einen Neuaufbau überstehen.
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

**(angepasst durch ADR 0003)** Der SD-Importer legt die Zeile mit allen Zeilen der Datei in einer Transaktion an (Status `landed` oder `failed`); den Endstatus `complete`/`incomplete` setzt `processor`. Gespeichert wird nur noch `lines_total`, die übrigen Zeilenzahlen und `device_id` kommen per View aus `raw_processing`.

**(angepasst durch ADR 0004)** Bei `failed` speichert der SD-Importer den Grund in `imports.error` ([ADR 0004, G1](0004-logging.md#g1-importserror)).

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

Die Schätzung beim Ingest ist bewusst einfach: `ts_device = boots.ts_anchor + up`. Der Anker (`ts_received − up` bzw. `Import-Zeitpunkt − up` beim ersten Kontakt mit dem Boot) wird einmal gesetzt und nie geändert, damit die Schätzung für denselben Datensatz immer gleich ist und Duplikate trotz `ts_device` im Schlüssel erkannt werden. **(angepasst durch ADR 0002)** Bessere Schätzungen liefert das Korrekturmodell (C3). `ts_quality` ist `synced`, wenn der Pico `ts` gesetzt hat.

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
- Sie schreibt die Parameter zusätzlich in `clock_corrections` der Rohdaten-DB. **(angepasst durch ADR 0003)** Als periodischer Abgleich: fehlende Korrekturen werden nachkopiert, Boots, die es noch nicht gibt, beim nächsten Lauf. Beim Neuaufbau wird `clock_corrections` mitgeleert und so wieder gefüllt.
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

### D1. Chunk-Intervall: 1 Tag, `telemetry` 30 Tage

| Hypertable | Chunk-Intervall |
|---|---|
| `raw_messages` | 1 Tag |
| `tcs_captures` | 1 Tag |
| `measurements` | 1 Tag |
| `telemetry` | 30 Tage |

**Randbedingungen:** 1–3 Picos gleichzeitig, Messintervall 0,25–1 Hz, eine Messreihe dauert höchstens einen Tag, Host mit 16 GB RAM. Eine Messreihe liegt damit in höchstens zwei Chunks. Die Auswertung filtert neben `device_id`/`run_id` auch den Zeitraum aus `runs`, damit nur diese Chunks gelesen werden.

**Schätzung** für den ungünstigsten Fall (1 Hz, 3 Picos, 4 TCS3448-Messungen pro Zyklus, inklusive Indizes; bei 0,25 Hz ein Viertel):

| Tabelle | pro Tag | Chunk 1 Tag | Chunk 7 Tage | Chunk 30 Tage |
|---|---|---|---|---|
| `raw_messages` (~2 KB/Nachricht) | ~510 MB | ~0,5 GB | ~3,6 GB | ~15 GB |
| `tcs_captures` | ~330 MB | ~0,3 GB | ~2,3 GB | ~10 GB |
| `measurements` | ~65 MB | ~65 MB | ~0,5 GB | ~2 GB |
| `telemetry` | ~3 MB | ~3 MB | ~20 MB | ~90 MB |

Faustregel: Der aktive Chunk samt Indizes sollte in etwa 25 % des RAM passen (hier 4 GB, real weniger, weil Grafana, Prometheus, Mosquitto, Ergebnis-DB und Auswertung mitlaufen).

| Variante | Tradeoff |
|---|---|
| **A: 1 Tag, `telemetry` 30 Tage** ✅ | Viel RAM-Reserve, auch bei höherer Datenrate; passt zu „Messreihe ≤ 1 Tag“. ~180 Chunks pro Tabelle und Halbjahr, unkritisch. |
| B: 7 Tage, nur `raw_messages` 1 Tag | Weniger Chunks; `tcs_captures` bei ~2,3 GB, eng bei Datenraten über 1 Hz. |
| C: alles 7 Tage | Am einfachsten; `raw_messages` mit ~3,6 GB nahe am Richtwert. |

Allgemein: Kleinere Chunks halten den aktiven Index im RAM und lesen bei kurzen Zeiträumen weniger, erzeugen aber mehr Chunks (Planungsaufwand ab einigen Tausend) und komprimieren schlechter. Das Intervall lässt sich später ändern und gilt dann für neue Chunks. Nach der ersten echten Messreihe nachmessen.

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

**Ablage:** SQL-Dateien in `db/raw/migrations/` und `db/results/migrations/`, das Skript im Paket `pipeline` (z. B. `src/pipeline/migrate/`). Das Dockerfile kopiert `db/` in der letzten Stufe ins Image (`/app/db`); das Skript bekommt den Pfad konfigurierbar (lokal `./db`, im Container `/app/db`).

| Variante | Tradeoff |
|---|---|
| **`db/` ins Image kopieren** ✅ | Image ist in sich vollständig, Migrationen passen zur Image-Version; `db/` bleibt ein eigener Ordner neben `src/`. Eine Zeile mehr im Dockerfile, Pfad muss konfigurierbar sein. |
| SQL-Dateien als Paketdaten in `src/pipeline/`, gelesen per `importlib.resources` | Automatisch im Image, gleicher Pfad lokal und im Container. `db/` würde überflüssig; Einbindung von Nicht-Python-Dateien durch `uv_build` wäre zu prüfen. |
| `db/` per Volume in den `migrate`-Service einbinden | Keine Image-Änderung, Änderungen ohne Neubau verfügbar. Image allein kann die DB nicht anlegen; Image- und Migrationsversion können auseinanderlaufen. |

**Ablauf des Skripts in zwei Phasen:**

1. **Bootstrap als Superuser** (`POSTGRES_USER`), bei jedem Lauf:
   - führt `db/raw/bootstrap.sql` aus (bzw. `db/results/bootstrap.sql`): `CREATE EXTENSION IF NOT EXISTS timescaledb`, Rollen mit `LOGIN` anlegen, falls sie fehlen (`DO`-Blöcke, da es kein `CREATE ROLE IF NOT EXISTS` gibt), `migrator` zum Owner der Datenbank machen (seit PostgreSQL 15 darf sonst nur der DB-Owner in `public` anlegen).
   - setzt danach die Passwörter aus `.env` per `ALTER ROLE … PASSWORD …` (Python, da SQL `.env` nicht lesen kann).
   - `bootstrap.sql` liegt **außerhalb** von `migrations/`, läuft nicht über `schema_migrations`, muss idempotent sein und darf sich ändern.
2. **Migrationen als `migrator`**: jede fehlende Datei in einer eigenen Transaktion, zusammen mit dem Eintrag in `schema_migrations` (Dateiname, SHA-256, Zeitpunkt). Ein Advisory Lock verhindert parallele Läufe. Die erste Migration `001_base.sql` enthält Domains (`device_id_t`, `source_t`, `ts_quality_t`), `USAGE` auf `public` und Default Privileges; Extension und Rollen stehen dort nicht, weil `migrator` sie nicht anlegen darf. `schema_migrations` legt das Skript vor `001` an; die Default Privileges greifen dort deshalb nicht, und die Tabelle ist bewusst nur für `migrator` lesbar (Buchhaltung des Skripts, der Stand steht in der Ausgabe von `migrate`).

| Variante für den Bootstrap | Tradeoff |
|---|---|
| **Eigene SQL-Datei `bootstrap.sql`** ✅ | Das ganze Schema inklusive Rollen ist als SQL lesbar. Datei muss idempotent sein und läuft außerhalb der Migrationshistorie. |
| Bootstrap komplett im Python-Skript | Ein Ort für alles mit Superuser-Rechten; Rollen stehen dann im Code statt bei den SQL-Dateien. |

Rollen gelten pro PostgreSQL-Server. Rohdaten- und Ergebnis-DB laufen in getrennten Containern und haben daher je einen eigenen Bootstrap mit eigenen Rollen. `migrator` braucht weder `SUPERUSER` noch `CREATEDB` oder `CREATEROLE`.

**Nur vorwärts:**

| Variante | Tradeoff |
|---|---|
| **Nur vorwärts** ✅ | Einfach; Korrekturen sind eine neue Migration, die Historie bleibt nachvollziehbar. Eine bereits angewendete Datei darf sich nie ändern; das Skript bricht bei abweichender Prüfsumme ab. Zurück geht es nur über eine neue Migration oder eine neue DB. |
| Mit `down`-Dateien | Zurückrollen möglich. Doppelter Aufwand; bei Hypertables mit Daten ohnehin heikel. |

**Ausnahme bis zur ersten echten Messreihe (ADR 0003):** Solange es keine echten Daten gibt, dürfen bestehende Migrationen direkt geändert werden; die lokale DB wird danach neu angelegt. So bleiben die Migrationen lesbar, als wäre der aktuelle Stand von Anfang an geplant gewesen. Ab der ersten echten Messreihe gilt „nur vorwärts“ ohne Ausnahme. Verworfen: die Änderungen durch ADR 0003 als Migration `007` (viel `ALTER`/`REVOKE`/`DROP`, Schema nur aus `001`–`007` zusammen verständlich).

**Hypertables mit der neuen Schreibweise:**

`CREATE TABLE … WITH (tsdb.hypertable, tsdb.partition_column = '…', tsdb.chunk_interval = '1 day', tsdb.columnstore = false)`. `tsdb.chunk_interval` ist in TimescaleDB 2.30 vorhanden (geprüft 2026-09-30); `set_chunk_time_interval()` ist nicht nötig.

| Variante | Tradeoff |
|---|---|
| **`CREATE TABLE … WITH (tsdb.hypertable, …)`** ✅ | Aktuelle Schreibweise, Tabelle und Hypertable in einem Statement. **`tsdb.columnstore = false` ist Pflicht:** Der Standard ist `true`, und über diesen Weg legt TimescaleDB automatisch eine Kompressions-Policy an (komprimiert nach einem Chunk-Intervall), was D2 widerspräche. |
| `CREATE TABLE` + `create_hypertable(…, by_range(…))` | Legt nie eine Kompression an. Zwei Statements, ältere Schreibweise. |

Nach dem Anlegen prüfen: `timescaledb_information.jobs` darf keine Columnstore-Policy enthalten, `timescaledb_information.dimensions` zeigt die Chunk-Intervalle.

### E2. Rollen und Rechte: Unveränderlichkeit von der DB erzwungen

| Rolle | Rechte |
|---|---|
| `migrator` | eigene Rolle, Owner der Datenbank und aller Objekte, DDL; manuelle Korrekturen |
| `ingestor` | **(angepasst durch ADR 0003)** MQTT-Ingest und SD-Importer: nur `INSERT` auf `raw_messages` und `imports`, sonst `SELECT`; `USAGE` auf die Sequenzen. **(angepasst durch ADR 0004)** Zusätzlich `INSERT` auf `ingest_events` |
| `processor` | **neu durch ADR 0003:** `INSERT` + `SELECT` auf Datentabellen und alle Tabellen, deren Zeilen er nur anlegt (`devices`, `run_events`, `device_status`, `annotations`, `commands`, `run_tags`, `raw_processing`); zusätzlich `UPDATE` auf `boots`, `sessions` (Platzhalter auffüllen), `imports` (nur `status`) und **spaltenweise** auf `runs` (ohne `notes`); `USAGE` auf die Sequenzen. `run_tags`: nur `INSERT` (Historie) |
| `evaluator` | `SELECT` überall; Schreibrecht nur auf `clock_corrections` |
| `grafana_ro` | nur `SELECT` |

| Variante | Tradeoff |
|---|---|
| **Getrennte Rollen + Rechte-Schutz** ✅ | Prinzip 3 wird von der DB garantiert; Grafana kann nichts verändern. Fehlerhafte Importe lassen sich nur manuell mit `migrator` bereinigen (gewollt). |
| Getrennte Rollen ohne feingranularen Schutz | Weniger Konfiguration. Unveränderlichkeit nur per Konvention. |
| Ein Nutzer (bisheriger Stand) | Einfach. Grafana-Nutzer könnten per SQL-Editor Tabellen löschen. |

**`migrator` als eigene Rolle:**

| Variante | Tradeoff |
|---|---|
| **Eigene Rolle `migrator`** ✅ | Migrationen laufen nicht mit Superuser-Rechten; alle Objekte gehören einer klar benannten Rolle. Für `CREATE EXTENSION` und das Anlegen der Rollen braucht es trotzdem den Superuser (Bootstrap, E1). |
| `POSTGRES_USER` (Superuser) als `migrator` | Keine zusätzliche Rolle. Migrationen laufen mit vollen Rechten. |

**Passwörter:** Das Migrationsskript legt die Rollen im Bootstrap an und setzt ihre Passwörter bei **jedem Lauf** aus `.env` (`ALTER ROLE … PASSWORD …`, sicher zusammengesetzt mit `psycopg.sql.Literal`, da DDL keine Bind-Parameter kennt). Damit stehen keine Geheimnisse in SQL-Dateien oder im Git, und ein geändertes Passwort in `.env` greift beim nächsten `migrate`. Verworfen: Passwörter einmalig von Hand setzen (einfacher, aber nicht reproduzierbar). `compose.yaml` muss dafür pro Dienst eigene Zugangsdaten erhalten.

**Ablage der Rechte:** Schreibrechte stehen gesammelt in der Migration `006_grants.sql`, nicht bei den einzelnen Tabellen. Bis sie gelaufen ist, kann nur `migrator` schreiben; da alle Migrationen in einem Lauf angewendet werden, ist das unkritisch.

**Default Privileges** (`ALTER DEFAULT PRIVILEGES FOR ROLE migrator …`) geben spätere Tabellen automatisch an `grafana_ro` und `evaluator` frei (**angepasst durch ADR 0003:** auch an `processor`); Rechte auf Hypertables gelten auch für deren Chunks.

---

## Offene Punkte

- Fortlaufendes `up` in der Firmware sicherstellen (C1). Topics stehen in `datenspec.topics`. Die Schemaänderungen sind mit `v2` umgesetzt (zuletzt `datenspec` v0.3.0), siehe [ADR 0002](0002-rohdaten-db-spalten.md#schemaänderungen-v1--v2).
- Umgesetzt in `compose.yaml`: `ingestor` und `sd-importer` melden sich als `ingestor` an, `evaluator` als `evaluator`, Grafana als `grafana_ro`; nur `migrate` nutzt den Superuser. Dienst `processor` meldet sich als `processor` an (ADR 0003)

[`docs/architecture.md`](../architecture.md) ist an ADR 0001, ADR 0002, ADR 0003 und ADR 0004 angeglichen.
