# ADR 0007: Zugriffsschutz des MQTT-Brokers

Stand: 2026-10-05
Status: angenommen und umgesetzt, mit offenen Punkten (siehe Ende)

Legt fest, wer sich am Broker anmelden darf und wer welche Topics schreiben und lesen darf. Grundlage: [`architecture.md`](../architecture.md) §4.1 (Topics, ACLs), [ADR 0006](0006-mqtt-ingest.md) (Broker-Konfiguration, `start.sh`), Schritt 12 aus [`plan-mqtt-ingest.md`](../plan-mqtt-ingest.md). Bisher galt `allow_anonymous true`: jedes Gerät im Netz durfte alles, auch Befehle senden, retained Zustände löschen oder den Ingestor über seine Client-ID verdrängen.

## Überblick

| Bereich | Entscheidung |
|---|---|
| Mechanismus | `password_file` + `acl_file` von Mosquitto |
| Picos | ein Benutzer je Pico, Benutzername = `device_id` |
| Dienste | eigene Benutzer `ingestor`, `laptop`, `healthcheck` |
| Verschlüsselung | vorerst keine (Klartext auf 1883) |
| Herkunft der Passwörter | `.env`; `uv run tools/dev.py mqtt-users` (auch `up`) erzeugt `data/mqtt/passwd` |
| Schalter | `MQTT_AUTH` (`on` Standard, `off` mit Warnung) in `start.sh` |
| Client-IDs | frei; Übernahme fremder Sessions bewusst nicht verhindert |

## A. Mechanismus: `password_file` + `acl_file`

| Variante | Tradeoff |
|---|---|
| **`password_file` + `acl_file`** ✅ | Zwei Textdateien; Passwörter gehasht mit `mosquitto_passwd`, ACLs mit Platzhaltern (`%u`). Gut prüfbar, die ACL steht im Git (`infra/mosquitto/acl`). Benutzer anlegen nur per Datei und Neustart. |
| Dynamic-Security-Plugin | Benutzer, Gruppen, Rollen zur Laufzeit (`mosquitto_ctrl`); kann Client-IDs an Benutzer binden. Mehr Konzepte; der Broker schreibt die Datei selbst, schlecht im Git zu halten. |
| Client-Zertifikate (TLS) | Kein Passwort. Eigene CA, Zertifikat je Pico, TLS-Kosten auf dem Pico (C). |
| nur Netz abschotten | Kein Aufwand. Schützt nur, solange das Netz dicht ist. |

## B. Benutzer und Rechte

| Benutzer | schreibt | liest |
|---|---|---|
| Pico (`<device_id>`) | `thesis/<id>/data`, `tele`, `err`, `log`, `info`, `run`, `status` (auch Last Will), `alert/+`, `cmd/ack` | `thesis/<id>/cmd`, `thesis/all/cmd` |
| `ingestor` | nichts | `thesis/#` |
| `laptop` | `thesis/+/cmd` (einschließlich `thesis/all/cmd`), `thesis/laptop/session`, `annotation`, `tag` | `thesis/#` (Rückmeldungen der Befehle, Mitlesen zur Fehlersuche) |
| `healthcheck` | nichts | `$SYS/broker/uptime` |
| anonym | – (abgewiesen) | – |

| Teilfrage | Gewählt | Verworfen |
|---|---|---|
| Identität der Picos | ein Benutzer je Pico: Ein Pico schreibt nur unter seiner eigenen ID; ein verlorenes Passwort betrifft einen Pico | ein gemeinsamer Pico-Benutzer mit ACL über die Client-ID (jeder mit dem Passwort kann jeden Pico vortäuschen); gemeinsamer Benutzer ohne Einschränkung |
| Healthcheck | eigener Benutzer; das Passwort steht im Befehl und damit in `docker inspect` | zweiter, anonymer Listener nur im Container (`per_listener_settings`); nur den Port prüfen |
| Mitlesen | der Benutzer `laptop` liest `thesis/#` | eigener Benutzer `monitor` |

Die Pico-Rechte stehen als `pattern`-Zeilen in der ACL und gelten damit formal für jeden Benutzer: `ingestor`, `laptop` und `healthcheck` dürften z. B. `thesis/ingestor/data` schreiben. Diese Topics liest niemand als Pico-Daten (keine gültige `device_id`). `pattern read thesis/all/cmd` enthält kein `%u`; Mosquitto warnt deshalb beim Start („does not contain '%c' or '%u'“). Die Warnung ist erwartet.

**Geprüft (2026-10-05, Integrationstests `tests/integration/test_mqtt_acl.py`):**

- Anonym und mit falschem Passwort: abgewiesen.
- Ein Pico schreibt unter seiner ID; unter einer fremden ID, auf `cmd` oder `thesis/laptop/…` antwortet der Broker mit MQTT v5 „not authorized“.
- Ein Abo auf `thesis/#` nimmt der Broker von einem Pico **an**, stellt aber nur zu, was die ACL zum Lesen erlaubt (eigene Befehle, `thesis/all/cmd`).
- Ein Last Will auf ein fremdes Status-Topic wird beim Anmelden angenommen, beim Auslösen aber verworfen.
- Mit MQTT 3.1.1 verwirft der Broker abgelehnte Nachrichten **still** (kein „not authorized“). Eine falsche ACL verliert dann Daten eines Picos, ohne dass er es merkt; deshalb deckt der Test jedes Topic eines Picos ab.

## C. Verschlüsselung: vorerst keine

| Variante | Tradeoff |
|---|---|
| **Klartext** ✅ | Keine Änderung an Firmware und Werkzeugen. Passwörter und Daten im WLAN lesbar; durch einen Benutzer je Pico erlaubt ein mitgelesenes Pico-Passwort nur, diesen Pico vorzutäuschen (aber siehe D). |
| TLS mit Server-Zertifikat | Alles geschützt. Auf dem Pico 2 W geschätzt einige hundert ms bis wenige Sekunden Handshake pro Verbindungsaufbau und 30–50 KB RAM; CA auf jedem Pico; Gültigkeit braucht die Uhrzeit, die vor der ersten NTP-Synchronisation fehlt. |
| TLS-PSK | Kein Zertifikat, schneller Handshake, PSK-Identität als Benutzername. MicroPython kann PSK laut Doku (`psk_identity`, `psk_key`), sofern der Port mit PSK gebaut ist; Mosquitto über `psk_hint`/`psk_file`. **Spätere Option.** |
| nur das Passwort schützen | Mit MQTT nicht direkt möglich: Das Passwort steht in der ersten Nachricht derselben Verbindung. Challenge-Response (MQTT v5 Enhanced Authentication) braucht ein Auth-Plugin und MQTT v5 auf dem Pico. |

Die Zahlen zu TLS sind Schätzungen aus der Hardware (RP2350, 150 MHz, Krypto in Software), nicht gemessen.

## D. Client-IDs: frei

Mosquitto prüft mit `password_file` + `acl_file` nicht, welche Client-ID ein Benutzer angibt. Wer gültige Zugangsdaten hat, kann sich mit der Client-ID eines anderen verbinden und dessen Session übernehmen. Ohne Verschlüsselung (C) lassen sich Pico-Passwörter im WLAN mitlesen; damit könnte jemand den Ingestor (`pipeline-ingestor`) wiederholt verdrängen. Er beendet sich dann jedes Mal (ADR 0006, Fehlerbehandlung), Docker startet ihn neu, und die Alarme „Fehler in einem Pipeline-Dienst“ lösen aus.

| Variante | Tradeoff |
|---|---|
| **Client-IDs frei** ✅ | Keine Nebenwirkungen bei parallelen Verbindungen desselben Benutzers. **Bewusst akzeptiertes Risiko:** Übernahme fremder Sessions mit einem mitgelesenen Passwort. |
| `use_username_as_clientid true` | Client-ID = Benutzername, keine Übernahme fremder Sessions. Zwei Verbindungen mit demselben Benutzer verdrängen sich (z. B. zwei Laptop-Werkzeuge gleichzeitig). |
| Dynamic-Security-Plugin | Bindet Client-IDs gezielt. Widerspricht A. |

Wird das Risiko relevant (geteiltes Netz), sind `use_username_as_clientid` oder Verschlüsselung (C) die Auswege.

## E. Passwörter aus `.env`

| Variable | Benutzer |
|---|---|
| `MQTT_INGESTOR_PASSWORD`, `MQTT_LAPTOP_PASSWORD`, `MQTT_HEALTHCHECK_PASSWORD` | `ingestor`, `laptop`, `healthcheck` |
| `MQTT_PICO_<device_id>` (eine Variable je Pico, ID in Groß- oder Kleinbuchstaben) | `<device_id>` in Kleinbuchstaben |

`uv run tools/dev.py mqtt-users` liest diese Variablen (Umgebung vor `.env`), prüft sie (mindestens 6 Zeichen, gültige `device_id`), lässt sie von `mosquitto_passwd` im Broker-Image hashen (Klartext nur über stdin, nie als Datei) und schreibt `data/mqtt/passwd` (nicht im Git). Läuft der Broker, startet der Befehl ihn neu. `up` erzeugt die Datei vor dem Start ebenfalls. Fehler nennen nur Namen, keine Werte.

`start.sh` kopiert Passwort- und ACL-Datei nach `/tmp` und gibt sie dem Benutzer `mosquitto` mit Rechten `600`: Mosquitto verlangt das, und die eingebundenen Dateien gehören dem Benutzer des Hosts.

| Teilfrage | Gewählt | Verworfen |
|---|---|---|
| Herkunft | `.env` wie die DB-Rollen, ein Ort für alle Geheimnisse | `password_file` von Hand (nicht reproduzierbar); erzeugen in `start.sh` (alle Passwörter in der Umgebung des Broker-Containers) |
| Format für Picos | eine Variable je Pico: eine Zeile je Pico, leicht zu ergänzen | eine Liste in einer Variablen (unübersichtlich, Trennzeichen); eigene Datei `picos.env` |

**Ein neuer Pico** braucht damit: Zeile `MQTT_PICO_<id>=<passwort>` in `.env`, `uv run tools/dev.py mqtt-users`, dasselbe Passwort in die Firmware. Das ändert `architecture.md` §4.4: Neue Picos werden vom Ingestor weiterhin ohne Konfiguration angenommen, müssen aber am Broker angelegt sein.

## F. Schalter `MQTT_AUTH`

`start.sh` liest `MQTT_AUTH` wie `MQTT_PERSISTENCE` (ADR 0006, I9):

| Wert | Wirkung |
|---|---|
| `on` (Standard) | `allow_anonymous false`, `password_file`, `acl_file`. Fehlt `data/mqtt/passwd`, bricht der Broker mit Hinweis auf `mqtt-users` ab. |
| `off` | ohne Anmeldung, jeder darf alles. **Warnung** im Broker-Log (`WARNUNG: MQTT_AUTH=off …`) und als WARNING in der Startmeldung des Ingestors (zählt in `pipeline_log_messages_total`). Für den Simulator und die Fehlersuche. |

Mitgeschickte Zugangsdaten nimmt der Broker bei `off` ungeprüft an; Healthcheck und Ingestor brauchen deshalb keine zweite Konfiguration. Die Dienste lesen `MQTT_AUTH`, `MQTT_USERNAME`, `MQTT_PASSWORD` (`common/config/mqtt.py`); bei `on` ohne Zugangsdaten beenden sie sich mit „Ungültige Konfiguration“.

| Variante | Tradeoff |
|---|---|
| **Standard `on`** ✅ | Ohne Zutun geschützt; Fehler in den ACLs fallen schon in der Entwicklung auf. `.env` braucht die MQTT-Passwörter; der Simulator im lokalen Stack braucht `MQTT_AUTH=off`. |
| Standard `off` | Keine Einrichtung. Ungeschützt, bis jemand umschaltet; ACL-Fehler erst mit dem ersten echten Pico. |
| ohne Standard (Pflichtvariable) | Zwingt zur Wahl. Eine Zeile mehr in jeder `.env`. |

Die Integrationstests binden die Basisdatei `mosquitto.conf` ein und laufen ohne Anmeldung; `test_mqtt_acl.py` prüft die ACLs mit `on`.

## G. Vertrag für die Firmware

Für das Firmware-Repo:

- Anmeldung mit Benutzername = eigene `device_id` (16 Hex-Zeichen, Kleinbuchstaben) und dem Passwort aus `.env` der Pipeline, im Flash gespeichert.
- Client-ID frei wählbar (z. B. `pico-<device_id>`); sie muss nur pro Pico eindeutig sein.
- Last Will auf `thesis/<device_id>/status`.
- Bei MQTT 3.1.1 meldet der Broker abgelehnte Nachrichten nicht. Eine Verbindung mit falschem Passwort scheitert dagegen beim Anmelden (CONNACK „not authorized“); das sollte die Firmware loggen und als Fehler (`err`) melden, sobald sie wieder senden darf.

## Offene Punkte

- **TLS-PSK** (C) prüfen, wenn das Netz nicht abgeschottet ist: PSK im MicroPython-Port des Picos, PSK im Mosquitto-Image.
- **Laptop-CLI** (`src/pipeline/control/`, noch leer): Zugangsdaten `laptop` aus `.env`.
- **Simulator:** `picosim` meldet sich anonym an; im lokalen Stack braucht er `MQTT_AUTH=off`. Zugangsdaten je simuliertem Pico wären möglich, ändern aber mit jedem Seed die Liste in `.env`.
- **Namen** der Benutzer (`ingestor`, `laptop`, `healthcheck`), Variablen (`MQTT_PICO_<id>`) und Dateien (`data/mqtt/passwd`, `infra/mosquitto/acl`) sind Vorschläge.
