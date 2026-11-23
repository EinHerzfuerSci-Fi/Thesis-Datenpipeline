# ADR 0008: Datensicherung der Datenbanken

Stand: 2026-10-06, Dump-Befehl und Wiederherstellungstest 2026-11-23 (D, I)
Status: angenommen, teilweise umgesetzt: Dump-Befehl mit Hook in `local.yaml`/`usb.yaml`, Wiederherstellungstest, USB-Repo eingerichtet; lokales und Hetzner-Repo sowie Keyboard Maestro noch offen (siehe Ende)

Legt fest, wie die Rohdaten- und die Ergebnis-DB gesichert werden: eine Kopie auf dem Host außerhalb von Docker, eine auf einer USB-Platte und eine außer Haus. Grundlage: [`architecture.md`](../architecture.md) §1 (zwei Übertragungswege MQTT und SD-Karte), §4.4 (SD-Importer, `data/archive/`), §6 (eine DB-Technik, ein Backup-Verfahren), §8 (`tools/dev.py backup`/`restore` als Platzhalter), [ADR 0001](0001-rohdaten-db.md) (Rollen, Bootstrap, Migrationen) und [ADR 0003](0003-ingest-elt.md) (ELT: abgeleitete Tabellen entstehen aus `raw_messages`).

Randbedingungen:

- Host ist ein Mac mit **OrbStack**; später evtl. Windows. Die Volumes der Datenbanken liegen in der VM von OrbStack, nicht direkt im Dateisystem des Macs.
- `db-raw`: TimescaleDB 2.30.1 auf PostgreSQL 18; `db-results`: PostgreSQL 18.
- **Messdaten dürfen nicht verloren gehen.**
- Die USB-Platte ist nur gelegentlich angesteckt.
- Die Datenmenge ist klein (wenige Picos, ≤ 10 Messwerte pro Sekunde und Pico).

## Überblick

| Bereich | Entscheidung |
|---|---|
| Gesichert | Dumps beider DBs, `data/archive/`, `.env`, Konfiguration der Sicherung |
| Werkzeug | BorgBackup, gesteuert durch borgmatic |
| Auslöser | Keyboard Maestro: Zeit-Trigger, Volume-Trigger für die USB-Platte |
| Dumps | `pg_dump` als Dateien auf dem Host, letzte 48 bleiben liegen; als borgmatic-Hook, der bei Fehlern alarmiert, die Sicherung der Dateien aber nicht abbricht |
| Ziele | drei unabhängige Borg-Repos: lokal, USB, Hetzner Storage Box |
| Schutz außer Haus | Append-only-Schlüssel + tägliche Snapshots der Storage Box |
| Intervalle | Dump und lokal stündlich, Hetzner 2× täglich, USB beim Anstecken |
| Aufbewahrung | lokal `keep_hourly 48, keep_daily 30, keep_weekly -1`; USB unbegrenzt; Hetzner vorerst nie aufräumen |
| Ort der Konfiguration | nur auf dem Host, `~/.config/borgmatic/thesis/`; nicht im Repo (K) |
| Geheimnisse | 1Password als Tresor; im Betrieb Passphrasen im Schlüsselbund und der Append-only-Schlüssel als Datei; der uneingeschränkte Hetzner-Schlüssel nur im SSH-Agenten von 1Password (J) |
| Verlustfreiheit | SD-Karten + `data/archive/` schließen die Lücke zwischen zwei Sicherungen (H) |

## A. Was gesichert wird

| Teil | Gesichert | Begründung |
|---|---|---|
| `db-raw` | ✅ Dump | nicht ersetzbar: `raw_messages`, `imports`, `ingest_events`; die übrigen Tabellen leitet die Verarbeitung daraus ab (ADR 0003), sind im Dump aber ohnehin enthalten |
| `db-results` | ✅ Dump | klein; spart nach einem Ausfall die erneute Auswertung |
| `data/archive/` | ✅ | Originaldateien der SD-Karten; zweite, von der DB unabhängige Quelle der Rohdaten |
| `.env` | ✅ | nicht im Git; ohne sie fehlen die Passwörter der DB-Rollen und der Broker-Benutzer |
| `~/.config/borgmatic/thesis/` | ✅ | borgmatic-Konfiguration und Export der Keyboard-Maestro-Makros; liegt nur auf dem Host (K) |
| Rollen, globale Objekte | – | `bootstrap.sql` und `migrate` legen sie neu an, Passwörter kommen aus `.env` (ADR 0001, E1/E2) |
| Volumes von Grafana, Prometheus, Mosquitto | – | Dashboards und Datasources kommen aus dem Repo, Metriken verfallen nach 90 Tagen (ADR 0005), die Warteschlange des Brokers ist flüchtig |
| Volumes der DBs selbst | – | im laufenden Betrieb nicht konsistent kopierbar, an die genaue Version gebunden (D) |

## B. Werkzeug: BorgBackup mit borgmatic

| Variante | Tradeoff |
|---|---|
| **BorgBackup + borgmatic** ✅ | Deduplizierung, Kompression, Verschlüsselung auf dem Client, `prune`/`check`/`compact`. borgmatic beschreibt Quellen, Repos, Aufbewahrung und Hooks in YAML; die Konfiguration kann im Repo liegen. Unter Windows nur über WSL. |
| Borg direkt aus `tools/dev.py` | Alles im Repo und Zeile für Zeile erklärbar. Aufbewahrung, Prüfungen, USB-Erkennung, Reihenfolge und Fehlerbehandlung wären eigener Code. |
| Borg mit Vorta | Oberfläche, Benachrichtigungen, holt verpasste Läufe nach dem Ruhezustand nach. Konfiguration in Vortas eigener Datenbank; ein fehlschlagender Pre-Backup-Befehl bricht immer die ganze Sicherung ab; kein Auslöser beim Anstecken einer Platte; nur unter macOS/Linux. |
| restic | Läuft nativ unter macOS und Windows, OneDrive über rclone. Verworfen zugunsten von Borg (Wunsch des Nutzers, Borg 1.4.5 und Vorta schon vorhanden). |
| Kopia | Nativ unter macOS und Windows, eigener Zeitplaner und Oberfläche. Verworfen wie restic. |

Vorta wird auch nicht zum Ansehen der Archive eingesetzt; dafür reichen `borg list` und `borg mount`.

## C. Auslöser: Keyboard Maestro

| Variante | Tradeoff |
|---|---|
| **Keyboard Maestro** ✅ | Ein Werkzeug für Zeitplan und USB-Platte (Volume-Trigger), Benachrichtigung bei Fehlern mit wenig Aufwand, schon im Einsatz. Läuft nur bei angemeldetem Benutzer; Konfiguration liegt in Keyboard Maestro (als `.kmmacros` exportierbar); Shell-Aktionen haben einen minimalen `PATH`. Holt verpasste Läufe nicht nach. |
| launchd | Von Apple vorgesehen, holt einen verpassten Lauf nach dem Aufwachen einmal nach, plist im Repo versionierbar. Für die USB-Platte nur `StartOnMount` (reagiert auf jedes Einhängen). |
| cron | Einfach. Verpasste Läufe im Ruhezustand entfallen, unter macOS veraltet, geschützte Ordner brauchen Festplattenvollzugriff für `cron`. |
| Zeitplaner von Vorta | Entfällt mit B: Vorta kann borgmatic nicht starten. |

Folgen:

- Nach einem Neustart läuft keine Sicherung, bis sich jemand anmeldet. Mit FileVault ist keine automatische Anmeldung möglich.
- Der Mac darf nicht in den Ruhezustand gehen; das gilt für die Pipeline ohnehin. Verpasste Läufe holt Keyboard Maestro nicht nach.
- Keyboard Maestro meldet, wenn borgmatic mit einem Fehler endet. Ohne diese Meldung bliebe eine ausgefallene Sicherung unbemerkt.
- In den Makros absolute Pfade verwenden (`/opt/homebrew/bin/borgmatic`, `docker` von OrbStack).

## D. Dumps: `pg_dump` als Dateien, per borgmatic-Hook

### Verfahren

| Variante | Tradeoff |
|---|---|
| **`pg_dump` (logisch)** ✅ | Läuft im Betrieb, klein, unabhängig von der Version des Dateiformats. Stand eines Zeitpunkts; Lücke bis zum nächsten Dump (H). Wiederherstellung mit `timescaledb_pre_restore()`/`timescaledb_post_restore()` und **gleicher TimescaleDB-Version** (I). |
| `pg_basebackup` + WAL-Archivierung | Wiederherstellung auf jeden Zeitpunkt. Änderungen an der Postgres-Konfiguration, WAL-Aufräumen, aufwendigere Wiederherstellung, gleiche Hauptversion nötig. |
| pgBackRest | Voll-, Differenz- und Inkrementsicherung, mehrere Repos, Zeitpunkt-Wiederherstellung. Eigener Container mit Zugriff auf das Datenvolume; für die Datenmenge überdimensioniert. |
| Volume kopieren | Trivial. Nur mit gestoppter DB konsistent; an die genaue Version gebunden. |

### Form

| Variante | Tradeoff |
|---|---|
| **zusätzlich als Dateien auf dem Host** ✅ | Ordner außerhalb von Docker, die letzten 48 Dumps (2 Tage) bleiben liegen. Wiederherstellung ohne Borg möglich. Weil der Ordner mindestens 12 Dumps hält, enthält auch jede Sicherung nach Hetzner (2× täglich) jeden stündlichen Dump. Braucht Platz. |
| nur in Borg gestreamt (Datenbank-Hook von borgmatic) | Keine Zwischendateien; die Kopie auf dem Gerät ist das lokale Repo. Wiederherstellung immer über `borg extract`. |

Der Datenbank-Hook von borgmatic wird deshalb nicht genutzt; ein eigener Befehl schreibt die Dateien.

### Ausführung und Fehler

| Variante | Tradeoff |
|---|---|
| **borgmatic-Hook** ✅ | Ein Befehl vor `create` schreibt die Dumps. Er endet **immer mit 0** und alarmiert bei einem Fehler selbst; so sichert borgmatic `data/archive/` und `.env` auch, wenn OrbStack oder eine DB nicht läuft. Alles steht in der borgmatic-Konfiguration; borgmatic selbst sieht den Fehler nicht. |
| eigener Schritt in Keyboard Maestro vor borgmatic | Fehlerbehandlung dort, wo auch die übrigen Meldungen entstehen. Der Ablauf verteilt sich auf zwei Werkzeuge. |
| Hook mit Fehlercode | Ein Fehler bricht die Sicherung ab, Exit-Code 75 überspringt das Repo ganz; in beiden Fällen fehlen die Dateien. |

Einzelheiten:

- `docker compose exec -T db-raw pg_dump -Fc --compress=0 …`, ebenso `db-results`. Der Client im Container passt immer zur Server-Version.
- **Unkomprimiert**, damit Borg zwischen zwei Dumps deduplizieren kann; Borg komprimiert selbst (`zstd`).
- Erst in eine temporäre Datei schreiben, dann umbenennen. So sichert Borg nie einen halben Dump.

### Umsetzung (2026-11-23)

| Frage | Entscheidung | Verworfen |
|---|---|---|
| Ort des Befehls | **`tools/dev.py backup`**, Logik für Namen und Aufräumen in `pipeline.common.dumps` (Unit-Tests) | Skript `dump.sh` neben der Konfiguration (unabhängig vom Branch, aber unversioniert); beides (zwei Ebenen) |
| Welche Configs dumpen | **`local.yaml` und `usb.yaml`**: Beim Anstecken entsteht ein frischer Dump, auch solange der stündliche Lauf fehlt | nur `local.yaml` (USB nimmt den letzten stündlichen Dump); alle drei |
| Alarm | **macOS-Mitteilung** (`osascript display notification`) | zusätzlich Logdatei; Dialog, der bestätigt werden muss |

- `backup --hook` endet immer mit 0 und meldet Fehler als Mitteilung; ohne `--hook` Exit 1. Startet `uv` selbst nicht (z. B. auf einem Branch ohne den Befehl), meldet das ein `|| osascript …` im Hook.
- Der Befehl hängt wie `compose.yaml` an der Arbeitskopie `~/Github/Thesis-Datenpipeline` und deren Branch.
- Benutzer und DB nimmt `pg_dump` aus `POSTGRES_USER`/`POSTGRES_DB` des Containers; `.env` wird nicht gelesen.
- Name `<dienst>-<UTC, YYYYMMDDTHHMMSSZ>.dump`, je DB bleiben die neuesten 48 (`--keep`). Zwischendateien tragen die PID (`….dump.<pid>.tmp`), damit ein gleichzeitiger lokaler und USB-Lauf sich nicht stören; liegengebliebene werden nach einem Tag gelöscht.
- In `usb.yaml` läuft der Hook als `before: action` (`create`) nach der Prüfung `before: repository`; ohne Platte entsteht kein Dump.
- borgmatic liest die Passphrase (`encryption_passcommand`) vor allen Hooks: Fehlt der Eintrag im Schlüsselbund, bricht der Lauf ab, bevor gedumpt wird.

## E. Ziele: drei unabhängige Repos

| Repo | Ort | Schützt gegen |
|---|---|---|
| **lokal** | Platte des Macs, außerhalb von Docker | `reset-raw-db`, `docker volume rm`, Zurücksetzen von OrbStack, Fehlbedienung. Nicht gegen Ausfall oder Verlust des Macs. |
| **USB** | gelegentlich angesteckte Platte | Ausfall des Macs, Ausfall des Netzes oder Anbieters. Nicht gegen Feuer oder Diebstahl, wenn sie neben dem Mac liegt. |
| **Hetzner Storage Box** | außer Haus (Deutschland oder Finnland) | Verlust des Standorts. |

Alle drei sind **eigenständige Repos**, keine Kopien eines Repos. Die Borg-FAQ empfiehlt das: Ein beschädigtes lokales Repo würde sonst in die Kopien übernommen.

### Ziel außer Haus

Borg schreibt nicht direkt auf OneDrive, iCloud oder Proton Drive. Möglich wäre dort nur ein Spiegel des lokalen Repos über rclone (`borg with-lock <repo> rclone sync …`); ein Repo direkt im Sync-Ordner ist nicht verlässlich (Dateien nur in der Cloud, Abgleich während Borg schreibt, halb hochgeladener Stand).

| Variante | Tradeoff |
|---|---|
| **Hetzner Storage Box** ✅ | Borg läuft auf dem Server (SSH, Port 23, `--remote-path borg-1.4`; Hetzners Standard ist 1.2). Eigenständiges Repo; `check`, `list`, `mount` und einzelne Dateien ohne alles herunterzuladen. Kein rclone, keine ablaufenden OAuth-Tokens, nur ein SSH-Schlüssel. Snapshots und Append-only (F). Standort in der EU, Vertrag zur Auftragsverarbeitung möglich, keine Mindestlaufzeit. Kostet monatlich; ausgehender Port 23 muss offen sein. |
| OneDrive Personal (rclone) | rclone-Stufe 1 („production-grade“), schon bezahlt. Nur Spiegel des lokalen Repos; Prüfen und Wiederherstellen erst nach dem Herunterladen. |
| OneDrive der Hochschule (rclone) | Wie Personal; der Mandant kann rclone sperren, das Konto endet mit dem Studium. |
| Proton Drive (rclone) | rclone-Stufe 4 (experimentell, Beta, keine offizielle API). |
| iCloud Drive (rclone) | rclone-Stufe 4 (experimentell); das Token läuft nach 30 Tagen ab, danach `rclone reconnect` mit 2FA. |
| BorgBase | Wie die Storage Box, Append-only je Schlüssel in der Weboberfläche, Alarm bei ausbleibenden Sicherungen. Nicht gewählt. |

### USB-Platte

Eigenes Repo; Keyboard Maestro startet beim Einhängen der Platte (Volume-Trigger) den Lauf nur für dieses Repo. Das Repo enthält nur die Stände, zu denen die Platte angesteckt war. Dateisystem exFAT, falls die Platte auch unter Windows lesbar sein soll (dann immer auswerfen, kein Journal); sonst APFS.

## F. Schutz gegen Löschen auf der Storage Box

| Variante | Tradeoff |
|---|---|
| **Append-only + Snapshots** ✅ | Der Schlüssel für den Alltag darf nur anhängen. Ein Löschen über ihn markiert Archive nur als gelöscht; erst ein Schreibzugriff mit einem uneingeschränkten Schlüssel macht das endgültig. Dazu tägliche Snapshots der Storage Box, die nur in Hetzners Konsole verwaltet werden und vom Mac aus nicht löschbar sind. `prune`/`compact` entfallen für dieses Repo (G). |
| nur Snapshots | Einfacher, normaler Schlüssel mit `prune`. Schutz nur so weit zurück, wie Snapshots reichen. |
| ohne zusätzlichen Schutz | Ein kompromittierter Mac oder ein falsches `prune` löscht Archive endgültig. |

**Ungeklärt:** Hetzners Doku nennt den Append-only-Modus, beschreibt aber nicht, ob die Storage Box einen erzwungenen Befehl (`command="borg-1.4 serve --append-only …"`) in `authorized_keys` beachtet. Ohne ihn könnte der Schlüssel des Macs `authorized_keys` per SFTP überschreiben, und nur die Snapshots schützen. Nach der Einrichtung prüfen: Mit dem Alltagsschlüssel darf `borg delete` nichts endgültig entfernen und `sftp` muss abgelehnt werden.

Snapshots: Hetzner erlaubt je nach Tarif 10–40. Bei täglichen Snapshots und 10 Plätzen bleiben etwa 10 Tage, um ein unerwartetes Löschen zu bemerken.

## G. Intervalle und Aufbewahrung

| Repo | Intervall | Aufbewahrung |
|---|---|---|
| Dump-Ordner | stündlich | letzte 48 Dateien |
| lokal | stündlich (mit dem Dump) | `keep_hourly 48, keep_daily 30, keep_weekly -1` |
| Hetzner | 2× täglich | vorerst nie aufräumen; `skip_actions: [prune, compact]` |
| USB | beim Anstecken | unbegrenzt, kein `prune` |

- **Hetzner ohne Aufräumen** behält die vollständige Geschichte. Ein als gelöscht markiertes Archiv lässt sich zurückholen, solange kein uneingeschränkter Schlüssel in das Repo schreibt. Vor einem späteren Aufräumen mit diesem Schlüssel prüfen (`borg list`), dass kein Archiv unerwartet fehlt.
- **USB ohne Aufräumen** wächst stetig; bei dieser Datenmenge unkritisch. Größe mit `borg info` verfolgen.
- Weil Hetzner append-only läuft und andere Aktionen braucht als lokal und USB, bekommt jedes Repo eine eigene borgmatic-Konfiguration; Keyboard Maestro ruft sie mit `borgmatic --config …` auf.

## H. Verlustfreiheit der Messdaten

Eine Sicherung im Takt verliert, was seit dem letzten Lauf eingetroffen ist. Nahe null käme man mit Postgres allein nur über laufendes WAL-Streaming (D, verworfen). Die Pipeline hat stattdessen einen zweiten Weg: Jeder Pico schreibt seine Daten auch auf die SD-Karte, der SD-Importer legt die Originaldatei in `data/archive/` ab.

| Ausfall | höchster Verlust aus den Sicherungen | geschlossen durch |
|---|---|---|
| DB defekt, Mac intakt | ≤ 1 h (letzter Dump) | SD-Karten erneut importieren |
| Mac verloren | ≤ 12 h (letzte Sicherung nach Hetzner) | SD-Karten erneut importieren |

**Betriebsregel:** Eine SD-Karte wird erst gelöscht oder wiederverwendet, wenn ihre Datei in `data/archive/` liegt und eine Sicherung nach Hetzner sie enthält.

Nicht abgedeckt sind Daten, die nur per MQTT ankamen (z. B. bei defekter SD-Karte), im Zeitraum seit der letzten Sicherung.

## I. Wiederherstellung

- `db-raw` in einen neuen Container mit **derselben TimescaleDB-Version** (`timescale/timescaledb:2.30.1-pg18`). `timescaledb_post_restore()` bricht bei abweichender Version ab.
- Ablauf: Extension anlegen, `SELECT timescaledb_pre_restore();`, `pg_restore`, `SELECT timescaledb_post_restore();`.
- `db-results` mit `pg_restore`, ohne Sonderschritte.
- Rollen und Passwörter: `bootstrap.sql` und `migrate` mit der gesicherten `.env`.
- Ein Dump aus dem Dump-Ordner lässt sich direkt verwenden; ältere Stände mit `borg extract` oder `borg mount`.

### Wiederherstellungstest (2026-11-23)

`uv run tools/dev.py restore-test [--repo local|usb|hetzner] [--dir …]` spielt je DB den neuesten Dump in einen Wegwerf-Container ein (Image aus `compose.yaml`, also dieselbe Version wie live; kein veröffentlichter Port; mit `pre_restore`/`post_restore` bei TimescaleDB) und vergleicht die Zeilen je Tabelle mit der laufenden DB.

| Frage | Entscheidung | Verworfen |
|---|---|---|
| Form | **Befehl in `tools/dev.py`**: prüft die echten Sicherungen, von Keyboard Maestro planbar | Integrationstest mit `testcontainers` (prüft nur das Verfahren an Testdaten, nie die echten Dumps); beides |
| Quelle | **Dump-Ordner, mit `--repo` das neueste Archiv eines Borg-Repos** (prüft die ganze Kette inkl. Entschlüsselung) | nur Ordner; nur Borg-Repo |
| Fehler | **nur harte**: `pg_restore` meldet Fehler, Tabelle oder Hypertable fehlt, Tabelle im Dump leer, live gefüllt. Andere Abweichungen nur markiert (`*`) | Dump ≤ live für wachsende Tabellen (scheitert nach `rebuild-raw`); kein Vergleich mit live |

- Läuft die DB nicht, entfällt der Vergleich; geprüft wird dann nur, dass `pg_restore` fehlerfrei durchläuft.
- `--repo` entpackt in einen temporären Ordner, der danach gelöscht wird; Container werden auch bei Fehlern entfernt.
- Erster Lauf 2026-11-23 aus dem USB-Repo: `pg_restore` ohne Fehler und Warnungen, alle 25 Tabellen und 5 Hypertables gleich live. Die Warnung von `pg_dump` zu zirkulären Fremdschlüsseln in `continuous_agg` stört die Wiederherstellung nicht.

## J. Verschlüsselung und Schlüssel

Alle drei Repos sind verschlüsselt (`repokey-blake2`), je mit eigener Passphrase. Sie enthalten `.env` und damit alle Passwörter.

**1Password ist der Tresor, der Schlüsselbund von macOS dient dem Betrieb.** Auf dem Mac liegt für die unbeaufsichtigten Läufe nur, was wenig Schaden anrichten kann; was viel Schaden anrichten kann, geht nur bei entsperrtem 1Password.

| Geheimnis | Im Betrieb | In 1Password |
|---|---|---|
| Passphrasen der drei Repos | Anmelde-Schlüsselbund; borgmatic liest sie mit `encryption_passcommand: security find-generic-password -a borgmatic -s thesis-borg-<repo> -w` | ✅ Original |
| `borg key export` der drei Repos | – | ✅ |
| Hetzner-Schlüssel für den Alltag (append-only) | Datei `~/.ssh/hetzner_borg_appendonly`, SSH-Eintrag `hetzner-borg` mit `IdentityAgent none` | ✅ Kopie |
| Hetzner-Schlüssel uneingeschränkt (`repo-create`, Aufräumen, `authorized_keys`) | nur über den SSH-Agenten von 1Password, SSH-Eintrag `hetzner-borg-admin` | ✅ einziger Ort |

| Variante | Tradeoff |
|---|---|
| **1Password als Tresor, Schlüsselbund im Betrieb** ✅ | Läuft unbeaufsichtigt: Der Anmelde-Schlüsselbund ist entsperrt, solange jemand angemeldet ist, und Keyboard Maestro läuft ohnehin nur dann. Der uneingeschränkte Schlüssel ist nur bei entsperrtem 1Password nutzbar. Die Passphrasen liegen doppelt vor. 1Password gibt es auch unter Windows. |
| 1Password bei jedem Lauf (`op read`, SSH-Agent von 1Password) | Kein Geheimnis außerhalb von 1Password. Agent und CLI brauchen eine entsperrte App; bei gesperrtem 1Password scheitern die Läufe oder warten auf Touch ID. |
| Service-Account von 1Password | Unbeaufsichtigt möglich. Kein Zugriff auf Private- oder Personal-Tresore (eigener Tresor nötig); das Token muss wieder auf dem Mac liegen; für SSH keine Hilfe. |
| Schlüsselbund mit Apples Passwörter-App als Kopie | Alles von Apple. Einträge aus `security add-generic-password` werden nach bisherigem Kenntnisstand nicht über iCloud synchronisiert, also von Hand übertragen; der uneingeschränkte Schlüssel bräuchte eine eigene, getippte Passphrase; unter Windows nicht verfügbar. |
| nur Schlüsselbund | Keine Kopie außerhalb des Macs: Nach dessen Verlust sind USB- und Hetzner-Kopie wertlos. |

Beim ersten Zugriff aus Keyboard Maestro fragt macOS, ob `security` den Schlüsselbund lesen darf („Immer erlauben“).

## K. Ort der Konfiguration: nur auf dem Host

| Variante | Tradeoff |
|---|---|
| **nur auf dem Host** ✅ | `~/.config/borgmatic/thesis/` mit einer Datei je Repo (`local.yaml`, `hetzner.yaml`, `usb.yaml`) und gemeinsamen Teilen (`common.yaml`). Unabhängig vom Branch der Arbeitskopie: Ein Wechsel auf einen Branch ohne diese Dateien hält die Sicherung nicht an. Nicht versioniert und nicht im Repo dokumentiert; nach einem Verlust des Macs nur aus der Sicherung wiederherstellbar. |
| im Repo (`infra/backup/borgmatic/`) | Versioniert, in der Thesis zitierbar, neben den übrigen Konfigurationen unter `infra/`. Hängt am Branch der Arbeitskopie; hostspezifische Pfade im Repo. |
| Vorlage im Repo, Kopie auf dem Host | Wie `.env.example` → `.env`: dokumentiert und unabhängig vom Branch. Zwei Stände, die auseinanderlaufen können. |

- **Nicht in `~/.config/borgmatic.d/`** und nicht `~/.config/borgmatic/config.yaml`: Das sind Standardorte von borgmatic, ein bloßes `borgmatic` würde sonst sichern. Keyboard Maestro ruft jede Datei mit `-c` auf.
- Der Ordner ist Teil der Sicherung (A); dort liegt auch der Export der Keyboard-Maestro-Makros (`.kmmacros`).
- In den Dateien steht nichts Geheimes: Passphrasen kommen aus dem Schlüsselbund, Benutzer und Host der Storage Box nur aus `~/.ssh/config` (Alias `hetzner-borg`).
- Dump-Ordner und lokales Repo liegen außerhalb der Arbeitskopie (`~/Backups/thesis-datenpipeline/`), damit `git clean` oder ein neues Klonen sie nicht berührt.

## Folgen

- **Windows später:** borgmatic und Keyboard Maestro gibt es nur unter macOS/Linux. Unter Windows liefe Borg nur in WSL, ausgelöst durch die Aufgabenplanung. Die borgmatic-Konfiguration bleibt verwendbar; die Repos bleiben lesbar.
- Die Platzhalter `backup`/`restore` in `tools/dev.py` sind nicht mehr der Weg der regelmäßigen Sicherung (siehe offene Punkte).

## Offene Punkte

- **Append-only auf der Storage Box** einrichten und prüfen (F); sonst nur Snapshots als Schutz.
- **`~/.ssh/config`** mitsichern (enthält Benutzer und Host der Storage Box, keine Schlüssel) oder nicht.
- ~~**Dump-Befehl**~~: entschieden und umgesetzt 2026-11-23, siehe D, Umsetzung.
- **Einrichtung auf dem Host:** USB-Repo eingerichtet und gesichert (2026-11-23); offen: Passphrasen, `repo-create` und `key export` für lokal und Hetzner, Keyboard-Maestro-Makros (Zeit- und Volume-Trigger `BorgUSB`).
- **`tools/dev.py restore`** für den Ablauf in I, oder Wiederherstellung von Hand nach Anleitung.
- ~~**Wiederherstellungstest**~~: umgesetzt 2026-11-23, siehe I. Offen: wie oft und von wem ausgelöst (z. B. Keyboard Maestro wöchentlich mit `--repo local`, Meldung bei Exit ≠ 0).
- **`data/exports/`** sichern oder nicht (Ausgaben der Auswertung, wiederholbar).
- **Wie oft und wann** die Hetzner-Archive auf unerwartetes Löschen geprüft werden.
- **Namen** von Ordnern (`~/Backups/thesis-datenpipeline/{dumps,borg-local}`, `~/.config/borgmatic/thesis/`), Repos und Konfigurationsdateien sind Vorschläge.
