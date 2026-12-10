# ADR 0013: Automatischer Abgleich MQTT ↔ SD

Stand: 2026-12-10 (C3 in zweiter Runde am selben Tag geändert)
Status: umgesetzt (2026-12-10) nach [`plan-abgleich.md`](../plan-abgleich.md); Abweichungen dort in Abschnitt 13, noch nicht im laufenden Stack geprüft

Legt fest, wie die Pipeline die MQTT- und die SD-Kopie derselben Datensätze im Betrieb selbst vergleicht: welcher Dienst das tut, wann, über welche Einheit und was er speichert. Bisher geschieht das nur von Hand in [`notebooks/mqtt_sd_vergleich.ipynb`](../../notebooks/mqtt_sd_vergleich.ipynb). Grundlage: [`architecture.md`](../architecture.md) §4.5 (Auswertung, zweite Auswertung „inklusive Abgleich MQTT ↔ SD“) und §6 (Ergebnis-DB, `source_comparison`, Parquet-Archiv), [ADR 0001](0001-rohdaten-db.md) (Rolle `evaluator`, Bootstrap und Migrationen), [ADR 0005](0005-metriken.md) B5 (Metriken des `evaluator`), [ADR 0008](0008-backup.md) (offener Punkt `data/exports/`), [ADR 0009](0009-processor.md) (Abschluss der Importe, Duplikate, `superseded`), [ADR 0012](0012-sd-importer.md) (Import je Datei). Punkte in diesen Dokumenten, die sich dadurch ändern, sind dort mit **(angepasst durch ADR 0013)** markiert.

Dieser ADR regelt nur den Abgleich. Die übrigen Inhalte der Auswertung (§4.5: erste Auswertung nur mit MQTT, Zeitkorrektur, Statistik je Messreihe) und die übrigen Tabellen der Ergebnis-DB (`evaluations`, `run_results`) bleiben offen.

## Überblick

| Bereich | Entscheidung |
|---|---|
| Ort | eigener Dienst `evaluator` (`src/pipeline/evaluation/`), liest nur die Rohdaten-DB (Rolle `evaluator`), schreibt nur die Ergebnis-DB und `data/exports/` (A) ✅ |
| Auslöser | Abfrage in festen Abständen, **alle 4 Stunden**, und einmal beim Start (B) ✅ |
| Anstoß | ein SD-Import, den der `processor` abgeschlossen hat (`complete`/`incomplete`) (C1) ✅ |
| Einheit | **ein Boot** `(device_id, boot_id)`, kumuliert über alle SD-Importe, die ihn enthalten (C2) ✅ |
| MQTT-Gegenstück | jeder Datensatz wird über `uptime_ms` und die Telemetrie (`sd_state`) eingestuft: Karte gesteckt → erwartet, Übergang → unsicher, Karte fehlt → nicht erwartet; ab `seq` 0, bis zum Ende des Boots (C3, O2 + U1) ✅ |
| Sollbereich Messdaten | Runs mit Ende: `seq` `0 … n_data − 1` gegen **beide** Wege, ergibt „auf keinem Weg“ (C3, O3) ✅ |
| Datenstand | Menge der `import_id`s des Boots + `analysis_version`; ändert sich eins, wird neu abgeglichen, alte Ergebnisse bleiben (C4), Vorschlag |
| Ergebnis | Zusammenfassung in der Ergebnis-DB, Details je Boot als Parquet in `data/exports/` (D) ✅ |
| Tabellen | `measurements`, `tcs_captures`, `telemetry`, `logs`, `errors`, `command_acks` mit Werten; `runs`, `boots` nur Vorhandensein; `alerts` nicht (E), Vorschlag |

---

## A. Ort des Abgleichs

| Variante | Tradeoff |
|---|---|
| **Eigener Dienst `evaluator`** ✅ | So in §4.5 und §6 angelegt: liest nur die Rohdaten-DB, schreibt nur die Ergebnis-DB. `analysis_version` erlaubt, alte Boots mit einer neuen Version erneut abzugleichen. Die Logik aus dem Notebook (`compare`, `differences`) lässt sich mit pandas fast direkt übernehmen. Größter Aufwand: neuer Dienst mit Metriken, Logging, Bootstrap und ersten Migrationen der Ergebnis-DB. |
| Im `processor` beim Abschluss eines Imports | Auslöser schon vorhanden. Vermischt Verarbeitung und Auswertung; der `processor` müsste in die Ergebnis-DB schreiben oder die Ergebnisse lägen in der Rohdaten-DB (widerspricht §6). |
| SQL-Views in der Rohdaten-DB | Wenig Code, immer aktuell. Nichts gespeichert, keine Versionierung; ein Vergleich über alle Spalten wäre je Tabelle auszuschreiben. |
| Notebook automatisch ausführen | Kaum neuer Code. Ergebnis ist ein Notebook, keine DB-Zeilen; als Betriebsdienst zerbrechlich. |

Der Dienst ist der in §4.5 geplante Auswertungs-Dienst. Er beginnt mit dem Abgleich als erster Analyse; weitere Analysen kommen als eigene Module unter `src/pipeline/evaluation/analyses/` dazu.

## B. Auslöser

| Variante | Tradeoff |
|---|---|
| **Abfrage in festen Abständen** ✅ | Wie in §4.5 („fragt periodisch“). Übersteht Abstürze, braucht keine Queue: Was nach einem Neustart fehlt, findet der nächste Durchlauf. |
| `LISTEN/NOTIFY` vom `processor` | Sofort. Benachrichtigungen gehen verloren, solange der Dienst nicht läuft; braucht das Abfragen trotzdem als Netz. |
| Ereignis `sd_import` in `run_events` | Gleich wie das Abfragen, nur mit anderer Quelle. Hängt an Runs; ein Boot ohne Run hätte kein Ereignis. |

**Abstand: 4 Stunden** (`EVAL_INTERVAL_S` = 14400), dazu ein Durchlauf direkt nach dem Start. Folge: Ein Ergebnis steht spätestens 4 h nach dem Abschluss des Imports in Grafana. SD-Daten kommen ohnehin erst Stunden nach der Messung (Befund im Notebook: 6 min bis 5,5 h bis zum Import), die Verzögerung fällt daneben kaum ins Gewicht. Wer sofort sehen will, startet einen Durchlauf von Hand (Plan, CLI `evaluate once`).

## C. Einheit und Datenstand

### C1. Anstoß: abgeschlossener Import

Ein Import zählt erst, wenn der `processor` jede seiner Zeilen verarbeitet hat (`imports.status` ∈ {`complete`, `incomplete`}, ADR 0009). Vorher steht nicht fest, welche Boots er enthält (`raw_processing` fehlt noch). Auf einen Import im Zustand `landed` wird nicht gewartet: Enthält er einen schon abgeglichenen Boot, ändert sich mit seinem Abschluss dessen Datenstand (C4), und der nächste Durchlauf gleicht den Boot erneut ab. Schon verarbeitete Zeilen eines laufenden Imports können dabei in die SD-Seite eingehen, ohne dass seine `import_id` im Ergebnis steht; das Ergebnis wird nach seinem Abschluss ohnehin ersetzt. `failed` enthält keine Zeilen und zählt nicht.

### C2. Einheit: Boot, kumuliert

Gewählt war zunächst „je SD-Import“. Eine Datei kann aber mehrere Boots enthalten, und zwei Dateien können denselben Boot teilweise doppelt enthalten. Entschieden ist deshalb: **Anstoß** ist der Import, **Einheit** ist der Boot.

| Variante bei Überschneidung | Tradeoff |
|---|---|
| jeder Import für sich | Einfach, ein Ergebnis je Datei. Summen über Importe zählen Datensätze doppelt; eine Lücke, die erst die zweite Datei schließt, bleibt im ersten Ergebnis stehen. |
| **kumuliert je Boot** ✅ | Ein neuer Import gleicht jeden betroffenen Boot mit **allen** SD-Kopien neu ab. Ergibt die Gesamtsicht „was hat die Karte von diesem Boot, was MQTT“. Die Abfrage wird einfacher: Die SD-Seite ist `source = 'sd'` des Boots, unabhängig von der Datei. Ein Ergebnis gehört nicht mehr zu genau einer Datei; die beteiligten `import_id`s stehen im Ergebnis (C4). |

Welche Boots ein Import enthält, steht in `raw_processing` (`device_id`, `boot_id`) der Zeilen mit `raw_messages.import_id`.

### C3. MQTT-Gegenstück: Kartenfenster aus der Telemetrie

`seq` zählt **je Typ** und beginnt immer bei 0: für `data` je Messreihe, für alle anderen Typen je Boot (§3, Datenspec). Ob ein Datensatz auf der Karte sein **müsste**, lässt sich aus den SD-Daten allein nicht sagen: Eine fehlende Zeile kann Verlust sein oder in einer Zeit liegen, in der keine Karte steckte. Diese Information liefert die Telemetrie: `tele.sd.state` (`telemetry.sd_state`) kommt etwa alle 60 s, auch per MQTT, wenn die Karte fehlt.

**Erste Runde** (am selben Tag ersetzt): Bereich = kleinste bis größte `seq` der SD-Kopien je Scope. Erzeugt keine falschen Verluste, sieht aber Verluste am Anfang und Ende nicht; der Befund im Notebook „Boot 34 seq 21 fehlt auf der Karte“ (vermutlich der Schreibpuffer beim Neustart) bliebe unsichtbar.

**Obere Grenze:**

| Variante | Tradeoff |
|---|---|
| O1 größte SD-`seq` | wie erste Runde |
| **O2 Ende aus `sd_state`** ✅ | Trennt „Karte gezogen“ von „Karte hat verloren“. Unsicher bis zu einem Telemetrie-Takt (~60 s) um jeden Wechsel; die Datensätze dort werden eigens gezählt. Meldet die Firmware stilles Versagen der Karte nicht als Zustand, bleibt es unsichtbar. |
| **O3 Sollbereich `n_data`** (nur Messdaten) ✅, zusätzlich | Für Runs mit Ende genau, ohne Schätzung, und zeigt „auf keinem Weg“. Nur `measurements`, nur Runs mit `runs.n_data`. |
| O4 nur zählen, was hinter der Karte liegt | Keine falsche Aussage; die Deutung bleibt dem Leser, Grafana kann nicht warnen. |
| O5 beendeter Boot ganz | Falsche Verluste, wenn die Karte gezogen wurde und das Gerät danach neu startete (Befund im Notebook: Karte ab 18:12 weg). |

**Untere Grenze:**

| Variante | Tradeoff |
|---|---|
| U0 kleinste SD-`seq` | Fehlender Anfang bleibt unsichtbar. |
| **U1 ab `seq` 0** ✅ | Genau, weil `seq` immer bei 0 beginnt. Eine Karte, die erst im laufenden Boot steckt, fängt dieselbe Einstufung über `sd_state` ab wie in O2. |

**Regel (O2 + U1).** Jeder Datensatz eines Boots, aus beiden Quellen, bekommt über seine `uptime_ms` die Telemetrie-Snapshots desselben Boots direkt davor und danach (beide Quellen, je `seq` einmal):

| Snapshot davor / danach | Einstufung |
|---|---|
| beide `CONNECTED` | **erwartet**: müsste auf der Karte sein |
| beide `DISCONNECTED` | **nicht erwartet**: Karte fehlte |
| verschieden, oder einer `DEGRADED` | **unsicher** |
| nur einer vorhanden (vor dem ersten, nach dem letzten Snapshot) | Zustand dieses einen; `DEGRADED` → unsicher |
| keine Telemetrie im Boot | Rückfall auf die erste Runde (SD-`seq`-Bereich), im Ergebnis gekennzeichnet |

Damit zählt ein Boot von `seq` 0 bis zu seinem letzten Datensatz, ein Wechsel der Karte mitten im Boot (ziehen, wieder stecken) ist abgedeckt, und es gibt keine Grenze je Scope mehr, sondern eine Einstufung je Datensatz. `uptime_ms` statt `ts_device`, weil die Uptime je Boot monoton und für jeden Typ exakt ist; `ts_device` kann vor dem ersten NTP-Sync um Minuten danebenliegen (Notebook: 348 s).

„Nur MQTT“ wird danach aufgeteilt: **erwartet** heißt Verlust auf der Karte, **unsicher** ist der Übergang, **nicht erwartet** ist kein Befund. „Nur SD“ und „beide“ werden nicht eingestuft gezählt; ein SD-Datensatz in einer Zeit „nicht erwartet“ deutet auf einen falschen `sd_state` und wird als Auffälligkeit gezählt.

**Sollbereich (O3).** Für jeden Run des Boots mit `runs.n_data` wird `0 … n_data − 1` gegen die `seq` **beider** Wege in `measurements` geprüft: `seq`s, die auf keinem Weg vorliegen, zählen als **auf keinem Weg**. Das ist die eigentliche Verlustrate des Systems; der Vergleich MQTT ↔ SD zeigt nur, welcher Weg was verloren hat. `tcs_captures` bekommt keinen Sollbereich (die Zahl der Aufnahmen je Zyklus steht nicht im Run-Ende). Runs ohne Ende (Befund im Notebook: Runs 27, 28) haben keinen Sollbereich; das steht im Ergebnis.

### C4. Datenstand (Vorschlag)

Ein Ergebnis gilt für `(device_id, boot_id, analysis_version, import_ids)`. Der Dienst gleicht einen Boot ab, wenn es für die aktuelle `analysis_version` kein Ergebnis mit genau dieser Menge abgeschlossener `import_id`s gibt. Ein neuer Import des Boots oder eine neue Version erzeugt ein neues Ergebnis; ältere bleiben stehen (§4.5, Prinzipien). Grafana zeigt je Boot das neueste.

MQTT-Datensätze, die erst **nach** dem Abgleich eintreffen (Puffer des Pico), lösen keinen neuen Abgleich aus. Das ist selten und bewusst hingenommen.

## D. Was gespeichert wird

| Variante | Tradeoff |
|---|---|
| nur Zusammenfassung | Klein, gut für Grafana. Für den Grund einer Abweichung braucht man das Notebook. |
| Zusammenfassung + Detailzeilen in der DB | Grafana zeigt die betroffenen Datensätze direkt. Mehr Zeilen, eigenes Schema. |
| **Zusammenfassung in der DB + Details als Parquet** ✅ | Details liegen fest für Thesis und Notebooks (§6, Parquet-Archiv), die Ergebnis-DB bleibt schlank. In Grafana nur Zahlen, keine einzelnen Datensätze. |

**Zusammenfassung** (Ergebnis-DB, Vorschlag, Spalten im Plan): ein Eintrag je Abgleich (Boot, Version, Parameter, `import_ids`, Zeitpunkt, Pfad der Details, ob die Einstufung aus der Telemetrie kam oder der Rückfall griff) und je Tabelle und Scope die Zahlen `beide`, `nur MQTT` (erwartet / unsicher / nicht erwartet), `nur SD`, `abweichend`, für `measurements` `auf keinem Weg` und `n_data`, und die abweichenden Spalten mit Anzahl (`jsonb`). Verweise auf die Rohdaten-DB nur über IDs (§6).

**Details** (Vorschlag): `data/exports/abgleich/<device_id>/boot_<boot_id>/<comparison_id>.parquet`, eine Zeile je Datensatz, der nur auf einem Weg vorliegt, abweicht oder auf keinem Weg vorliegt, mit Tabelle, Schlüssel, `side`, Einstufung (C3) und den abweichenden Spalten. Eine Datei je Abgleich, unveränderlich wie das Archiv. Ob `data/exports/` ins Backup gehört, ist in ADR 0008 offen; die Details lassen sich aus der Rohdaten-DB jederzeit neu erzeugen.

## E. Verglichene Tabellen und Spalten (Vorschlag)

| Tabelle | Vergleich | Grund |
|---|---|---|
| `measurements`, `tcs_captures` | Vorhandensein und Werte | Messdaten, Kern der Thesis |
| `telemetry`, `logs`, `errors`, `command_acks` | Vorhandensein und Werte | auf beiden Wegen geschrieben |
| `runs`, `boots` | nur Vorhandensein | die zweite Quelle wird `superseded` und nicht geschrieben (ADR 0009); Werte gibt es nur einmal. Zählt über `raw_processing`. |
| `alerts` | nicht | kommt laut Notebook nur über MQTT; würde immer „nur MQTT“ zeigen |

Ausgenommen vom Wertevergleich sind die Spalten, die sich zwischen den Wegen immer unterscheiden: `source`, `ts_received` (wie `TRANSPORT` im Notebook). Gleich gilt auch zwei leere Werte. Ob `alerts` doch auf die Karte kommt, hängt an der Firmware; dann wird die Tabelle aufgenommen.

---

## Folgen

- Neuer Dienst `evaluator` in `compose.yaml` (Rolle `evaluator` für die Rohdaten-DB, eigene Rolle für die Ergebnis-DB, Volume `data/exports`), Scrape-Ziel in `prometheus.yml`. Der Platzhalter-Kommentar in `compose.yaml` entfällt.
- Die Ergebnis-DB bekommt ihren ersten Stand: `db/results/bootstrap.sql` (Rollen `migrator`, `evaluator`, `grafana_ro`) und Migrationen für die Abgleich-Tabellen; `migrate` läuft auch mit `results`. Der Rest der Ergebnis-DB (`evaluations`, `run_results`, Zeitkorrekturmodelle) folgt mit seinem Entwurf und muss zu diesen Tabellen passen.
- ADR 0005, B5: `pipeline_evaluation_pending` zählt hier Boots mit abgeschlossenem Import ohne Ergebnis für ihren Datenstand; `pipeline_evaluation_runs_total` und `…_duration_seconds` bekommen das Label `analysis` (anfangs nur `source_comparison`). Wird mit der Umsetzung angepasst.
- ADR 0004, D2: Log-Ereignisse „Abgleich begonnen / fertig / gescheitert“ je Boot statt je Run. Wird mit der Umsetzung angepasst.
- Grafana: Panel „Abgleich MQTT ↔ SD“ je Boot (neuestes Ergebnis) in einem bestehenden oder neuen Dashboard; Datenquelle der Ergebnis-DB.
- Das Notebook bleibt für die Untersuchung einzelner Fälle; es kann später die Parquet-Details lesen statt neu zu rechnen.

## Offene Punkte

- **`DEGRADED`** ist in der Datenspec nicht näher bestimmt. Schreibt die Karte in diesem Zustand noch, könnte er als `CONNECTED` gelten; bis die Firmware das festlegt, gilt er als unsicher (C3).
- **Stilles Versagen der Karte:** Meldet die Firmware Schreibfehler nicht über `sd.state`, stuft C3 verlorene Datensätze trotzdem als „erwartet“ ein; das ist richtig, aber die Ursache bleibt offen. Umgekehrt: Bleibt `sd.state` nach dem Ziehen kurz `CONNECTED`, erscheinen einige Datensätze fälschlich als Verlust. Prüfen am Befund im Notebook (Karte ab 18:12 weg, Fehler `storage` um 18:13).
- **Breite der unsicheren Zone:** ein Telemetrie-Takt (~60 s). Ob `errors` mit `module = storage` die Grenze schärfen sollen, ist offen.
- **Firmware-Format** (ADR 0012): Aufteilung der Dateien je Boot oder Run ändert nichts an der Einheit, wohl aber, wie oft ein Boot neu abgeglichen wird.
- Beziehung zur **ersten Auswertung** nach §4.5 (nur MQTT, je Run): Läuft sie im selben Dienst und Takt, und wie zeigt Grafana Ergebnisse je Run neben denen je Boot?
- **Namen** (`evaluator`, Tabellen, Pfade, `EVAL_INTERVAL_S`, Label `analysis`) sind Vorschläge.
