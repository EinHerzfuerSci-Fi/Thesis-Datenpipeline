# Offene Änderungen am Nachrichtenschema

Sammelliste der Änderungen, die die Datenpipeline am Nachrichtenschema (Spec) braucht. Das Schema wird in einem separaten Repo aus Pydantic-Modellen erzeugt; `schemas/v2/` in diesem Repo ist nur die generierte Kopie. Die Liste wird während des DB-Aufbaus ergänzt und danach gesammelt im Schema-Repo umgesetzt.

Stand: 2026-09-30, Basis: Schema `v2`

## Zu ändern

| # | Änderung | Grund | Brechend? | Status |
|---|---|---|---|---|
| 1 | Neuer Typ `tag` (Details unten) | Tags pro Messreihe, Tabelle `run_tags` ([ADR 0002](adr/0002-rohdaten-db-spalten.md#run_tags)) | nein, neuer Typ | offen |
| 2 | Neues Topic für `tag` in `topics.py`, Vorschlag `thesis/laptop/tag` | Namensregel: Laptop-Nachrichten an die Pipeline tragen den Absender im Namen | nein | Topic-Name noch bestätigen |
| 3 | Neues Pflichtfeld `variety` in `session` (Details unten) | Art der Session, Spalte `sessions.variety` ([ADR 0002](adr/0002-rohdaten-db-spalten.md#sessions)) | ja, neues Pflichtfeld | offen |
| 4 | Konsistenzregeln angleichen, die die DB bereits prüft (Details unten) | Sonst lehnt die DB schemagültige Nachrichten ab | ja, strengere Validierung | offen |

## Zu entscheiden

Die Pipeline braucht diese Änderungen nicht; sie ignoriert die Felder und speichert sie nur im Original (`raw_messages`). Entfernen würde den Vertrag schlanker machen.

| # | Möglicher Eingriff | Hintergrund |
|---|---|---|
| A | `session.desc`, `session.setup`, `session.by` entfernen | Werden in der DB nicht gespeichert (ADR 0002, `sessions`) |
| B | `info.leds[].pin` entfernen | GPIO-Pins stehen in der Firmware-Konfiguration und werden in der DB nicht gespeichert (ADR 0002, `boots`) |

Entfernen ist eine brechende Änderung. Falls es noch keine produktiven Daten mit `v2` gibt, kann `v2` direkt geändert werden, sonst `v3`.

## Details

### 1. Typ `tag`

Vom Laptop (CLI) an die Pipeline, **ohne Pico-Header** (wie `session`, `annotation`). Setzt oder löscht einen Key/Value-Tag an einer Messreihe. Die Pipeline speichert jede Nachricht als Historie; der aktuelle Wert ist der mit dem neuesten `ts`.

| Feld | Typ | Pflicht | Bedeutung |
|---|---|---|---|
| `v` | integer | ja | Schema-Version |
| `k` | `"tag"` | ja | |
| `id` | string (UUID) | ja | von der CLI erzeugt; die Pipeline verwirft damit QoS-1-Duplikate |
| `dev` | string, `^[0-9a-f]{16}$` | ja | Pico der Messreihe |
| `run` | integer ≥ 0 | ja | Messreihe; (`dev`, `run`) identifiziert sie |
| `key` | string | ja | z. B. `distance` |
| `value` | string oder `null` | ja (Schlüssel), Wert nullable | `null` löscht den Tag |
| `ts` | number (Unix-Sekunden UTC) | ja | Zeit auf dem Laptop; bestimmt die Reihenfolge mehrerer Werte zum selben Schlüssel |

Konventionen wie in den übrigen Laptop-Typen: kurze Schlüssel, Beschreibungen auf Englisch, `x-since`, Pflichtschlüssel mit `null` statt optionaler Schlüssel.

Die Pipeline prüft **nicht**, ob die Messreihe existiert (kein Fremdschlüssel): Ein Tag darf vor dem Start-Datensatz der Messreihe ankommen.

### 2. Topic

| Name | Template | QoS | Retained | Sender | Empfänger | Payload |
|---|---|---|---|---|---|---|
| `tag` | `thesis/laptop/tag` (Vorschlag) | 1 | nein | laptop | pipeline | `tag` |

### 3. Feld `variety` in `session`

| Feld | Typ | Pflicht | Bedeutung |
|---|---|---|---|
| `variety` | `enum: normal, calibration, functional, flowrate` | ja | Art der Session |

Neues Pflichtfeld ist eine brechende Änderung: Falls es noch keine produktiven `session`-Nachrichten mit `v2` gibt, `v2` direkt ändern, sonst `v3`. Die Werte müssen exakt mit dem `CHECK` in `sessions.variety` übereinstimmen.

### 4. Konsistenzregeln

Die Rohdaten-DB prüft diese Regeln per `CHECK`; das Schema bisher nicht. Eine Nachricht, die das Schema akzeptiert, würde beim Schreiben abgelehnt und stünde nur mit Fehlervermerk in `raw_messages`.

| Regel | Stelle im Schema | DB-Constraint | Umsetzung im Schema |
|---|---|---|---|
| Die breitbandige `vis`-LED hat keine Peak-Wellenlänge | `info.leds[]`: `id = vis` ⇒ `peak_nm = null` (steht bisher nur in der Beschreibung) | `boots.led_vis_peak_nm IS NULL` | Validator bzw. `if`/`then` auf `id` |
| Freier Platz ≤ Kapazität | `info.sd.free <= info.sd.total` | `boots_sd_free_le_total` | Validator im Modell |
| Füllstand ≤ Kapazität | `tele.buf.fill <= tele.buf.cap` | `telemetry_buf_fill_le_cap` | Validator im Modell |
| Letzte Synchronisation nicht nach dem Snapshot | `tele.ntp.last_up <= up` (Header) | `telemetry_ntp_before_snapshot` | Validator im Modell (bezieht sich auf das Header-Feld `up`) |
| Ende einer Messreihe nach ihrem Start | `run` mit `ev = end`: `up` ≥ `up` und `seq` > `seq` des Start-Datensatzes derselben Messreihe | `runs_end_after_start`, `runs_seq_end_after_start` | Nicht als Schema prüfbar (zwei Nachrichten); in der Beschreibung von `run` als Zusicherung der Firmware festhalten |

Alternative, falls das Schema nicht strenger werden soll: die betreffenden `CHECK`s in der DB per neuer Migration lockern.

## Umsetzung im Schema-Repo

Beim Umsetzen: Modelle ändern, JSON-Schemas und `topics.py` neu erzeugen, Tests mit gültigen und ungültigen Beispielnachrichten ergänzen, danach `schemas/` in dieses Repo kopieren. Anschließend in diesem Repo ADR 0002 und `docs/architecture.md` von „noch nicht im Schema“ auf umgesetzt stellen und diese Liste leeren.
