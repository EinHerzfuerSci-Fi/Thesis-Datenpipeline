# ADR 0011: Befehle aus Grafana über eine HTTP→MQTT-Bridge

Stand: 2026-10-18
Status: Entwurf, umgesetzt (2026-10-18); alle Fragen entschieden, HTTP-Bibliothek: FastAPI + uvicorn. Formular im Stack geprüft (G). Offen ist nur noch der Abgleich mit der Firmware (siehe Ende)

Legt fest, wie Befehle (`cmd`, `act: start`/`stop`) aus einem Grafana-Dashboard an einen oder mehrere Picos gelangen. Grundlage: [`architecture.md`](../architecture.md) §4.1 (Topics), §4.3 (Steuerung vom Laptop, „später kann ein Control-Service mit REST-API dazukommen; das Befehlsformat bleibt gleich“), [ADR 0007](0007-mqtt-zugriff.md) (Benutzer und ACLs), `datenspec.models.laptop` (`CmdStart`, `CmdStop`). Bisher sendet nur der Benutzer `laptop` Befehle; die Laptop-CLI (`src/pipeline/control/`) ist noch leer.

## Überblick

| Bereich | Entscheidung |
|---|---|
| Weg | eigener Python-Dienst (HTTP→MQTT-Bridge) im Compose-Stack ✅ |
| Geräteauswahl in Grafana | Mehrfachauswahl-Variable aus `devices`/`device_status`, dynamisch ✅ |
| Mehrere Geräte | eine `cmd_id` je Gerät, je ein Publish auf `thesis/<id>/cmd` ✅ |
| „Alle“ in der Oberfläche | N Einzelbefehle an die gelisteten Geräte, **nicht** `thesis/all/cmd` ✅ |
| MQTT-Benutzer | eigener Benutzer `cmd-bridge`: schreibt `thesis/+/cmd` außer `thesis/all/cmd` (`deny`) und `thesis/laptop/session`, liest nichts ✅ (D-1) |
| DB-Rolle | eigene Rolle `cmd_bridge`, nur `SELECT` auf `runs_current` ✅ (D-2) |
| Absicherung des HTTP-Endpunkts | über Infinity-Datenquelle mit Token als Secret; Bridge ohne Host-Port ✅ (E) |
| Stopp mehrerer Geräte | Bridge liest die laufende Messreihe je Gerät aus `runs_current` ✅ (C-1) |
| HTTP-Status | `200` mit Status je Gerät; `400`/`401`/`503`, wenn nichts gesendet wurde ✅ (C-2) |
| Offline-Picos | jeder Befehl mit MQTT-v5-Message-Expiry (Bridge und CLI, Vorschlag 60 s); immer senden, keine Vorprüfung ✅ (F) |
| Sessions | Bridge legt auf Wunsch eine neue Session an (`new_session`), dann die Starts; keine Auswahl bestehender ✅ (H) |
| Grafana-Bedienelement | Business Forms (Volkov Labs) ✅ (G) |

## A. Weg: eigene Bridge

Grafana publiziert nicht selbst per MQTT: Button-Panels senden HTTP-Anfragen **aus dem Browser**, die MQTT-Datenquelle abonniert nur. Mosquitto hat keine HTTP-API. Es braucht also einen Übersetzer.

| Variante | Tradeoff |
|---|---|
| **A1: eigener Python-Dienst** ✅ | Prüft Befehle mit den Pydantic-Modellen aus `datenspec` (eine Quelle für Pico, CLI und Bridge); `common/log.py` (ADR 0004), Metriken (ADR 0005), pytest, Konfiguration aus `.env` wie die übrigen Dienste. Ein Dienst mehr, Code selbst zu schreiben. |
| A2: Node-RED | Schnell zusammengeklickt, Ablaufsteuerung ohne Code. Eigene Laufzeit (Node.js), Regeln der Spec ein zweites Mal in JavaScript, Konfiguration als `flows.json` schlecht im Git zu prüfen, zusätzliches Volume für das Backup (ADR 0008). |
| A3: Browser direkt zum Broker (WebSocket-Listener, mqtt.js im HTML-Panel) | Kein Dienst. MQTT-Passwort im Dashboard-JSON, für jeden Betrachter lesbar; widerspricht ADR 0007. |

Die Bridge ist der in §4.3 angekündigte Control-Service; das Befehlsformat bleibt unverändert, `datenspec` braucht keine neue Version.

## B. Mehrere Geräte und „Alle“

Das Ziel eines Befehls steht im Topic (`thesis/<id>/cmd` oder `thesis/all/cmd`, architecture §4.4); eine Teilmenge lässt sich darin nicht ausdrücken.

| Teilfrage | Gewählt | Verworfen |
|---|---|---|
| Teilmenge | **eine `cmd_id` je Gerät**: passt unverändert zu `commands` (Ziel aus dem Topic) und `command_acks`; je `cmd_id` ist sofort sichtbar, ob das Ack fehlt | eine `cmd_id` auf mehreren Topics (bricht „Ziel aus dem Topic“); `cmd_id` + Batch-ID (Spec- und Firmware-Änderung) |
| „Alle“ | **N Einzelbefehle an die gelisteten Geräte**: dieselbe Logik wie die Teilmenge, erwartete Acks stehen fest, kein Schreibrecht auf `thesis/all/cmd` nötig | `thesis/all/cmd`: erreicht auch ungelistete Picos und kommt gleichzeitig an, aber die DB weiß nicht, wer hätte antworten sollen |

Folgen:

- Die Einzelbefehle gehen nacheinander hinaus, wenige ms auseinander. Gegenüber der Genauigkeit der Pico-Uhren (ADR 0010) vernachlässigbar; die Startzeit der Messreihe setzt ohnehin der Pico.
- Die Liste ist so aktuell wie die letzte Aktualisierung des Dashboards. Ein eben hinzugekommener Pico fehlt bis dahin.
- Zusammengehörige Starts verbindet weiterhin `session` (siehe H).
- `thesis/all/cmd` bleibt dem Benutzer `laptop` vorbehalten, z. B. für einen Not-Stopp an alle Picos, die der Broker kennt.

## C. Schnittstelle

```
POST /commands
{
  "devices": ["0123456789abcdef", "fedcba9876543210"],
  "act": "start",      // oder "stop"
  "dur": 600,          // nur start; null = Standarddauer des Picos
  "profile": null,     // nur start; null = Standardprofil
  "new_session": {     // nur start, optional (H); null = ohne Session
    "title": "Kalibrierung Becken 2",
    "variety": "calibration"
  }
}

200 OK
{
  "session_id": "…",   // neue Session oder null
  "results": [
    {"device_id": "0123456789abcdef", "cmd_id": "…", "run": null, "status": "sent"},
    {"device_id": "fedcba9876543210", "cmd_id": null, "run": null, "status": "no_active_run"}
  ]
}
```

Ist `new_session` gesetzt, legt die Bridge zuerst die Session an (H). Status je Gerät: `sent` (PUBACK mit Reason Code < 128, auch `16` „No matching subscribers“, D-1), `no_active_run` (nur `stop`, nichts gesendet), `error` (Publish fehlgeschlagen, mit kurzem Grund).

- Die Bridge erzeugt je Gerät eine UUID und `ts`, baut daraus `CmdStart`/`CmdStop` und validiert gegen die Spec, bevor sie irgendetwas sendet. Ungültige Anfrage → `400`, **nichts** gesendet.
- Jede `device_id` muss dem Muster `[0-9a-f]{16}` folgen (`common/topics.py`, `DEVICE_ID`); `all` oder fremde Segmente weist die Bridge ab. Ob ein Gerät in `devices` steht, prüft sie bei `start` nicht (F1); ein unbekanntes Gerät antwortet einfach nicht.
- Publish mit QoS 1, nie retained (architecture §4.3), mit Message Expiry (F). MQTT v5, damit der Broker „not authorized“ meldet statt still zu verwerfen (ADR 0007, B).
- Die Mitschrift entsteht wie bisher: Der Ingestor liest `thesis/#` und landet jeden Befehl in `raw_messages`, der `processor` schreibt `commands`. Die Bridge schreibt nicht in die DB.

### C-1: Stopp mehrerer Geräte: die Bridge liest die laufende Messreihe

`stop` muss `run` nennen, und Run-Nummern zählen je Pico. Ein Stopp mehrerer Geräte braucht daher je Gerät die eigene Nummer.

| Variante | Tradeoff |
|---|---|
| C1: Stopp nur für ein Gerät je Anfrage | Nichts Neues. „Alle stoppen“ = N Klicks, Run-Nummern von Hand. |
| C2: eigenes Stopp-Formular listet laufende Messreihen statt Geräte | Bridge ohne DB-Zugang; nur geprüfte Funktionen von Business Forms. Zwei Formulare; Liste so aktuell wie die letzte Aktualisierung. |
| **C3: Bridge sucht die laufende Messreihe je Gerät in der DB** ✅ | Ein Formular für Start und Stopp, gleiche Geräteauswahl; jeder Absender (auch die CLI, falls sie die Bridge-Logik nutzt) bekommt den Stopp ohne Run-Nummer. Die Bridge braucht eine lesende DB-Rolle; der Stand hängt an der Verarbeitung durch den `processor`. |
| C4: Spec ändern, `stop` ohne `run` | Am einfachsten für alle Absender. Neue `datenspec`-Version, Firmware-Änderung, eine Sicherung weniger. |

Ablauf bei `act: stop`:

1. Je Gerät die jüngste Messreihe aus `runs_current` mit `effective_state` in (`running`, `overdue`) lesen. `overdue` zählt mit: Ohne Ende-Beleg kann sie noch laufen, und ein unpassender Stopp ist harmlos (der Pico antwortet `rejected`). `aborted` und `finished` zählen nicht.
2. Gibt es keine, Status `no_active_run`, nichts gesendet.
3. Sonst `CmdStop` mit dieser `run`; die Antwort nennt `run`.

Folgen:

- **Verzögerung:** Eine eben gestartete Messreihe steht erst nach Ingest und Verarbeitung in `runs` (typisch Sekunden). Ein Stopp direkt nach dem Start kann daher `no_active_run` melden; nochmals senden hilft.
- **Veralteter Stand:** Ist die Messreihe auf dem Pico schon beendet, aber in der DB noch `running`, antwortet der Pico `rejected`. Kein Schaden.
- **DB-Rolle:** eigene Rolle `cmd_bridge`, nur `SELECT` auf `runs_current` (D-2).
- Ändert F1 in einem Punkt: Die Bridge hat damit doch DB-Zugang, aber nur lesend und nur für den Stopp; eine Prüfung „online?“ vor dem Senden folgt daraus nicht.

### C-2: HTTP-Status: `200` mit Status je Gerät

| Variante | Tradeoff |
|---|---|
| **R1: `200` + Status je Gerät** ✅ | Der Code beantwortet genau eine Frage: Wurde etwas gesendet? Teilerfolg steht im Body und in der Ack-Tabelle. |
| R2: `207 Multi-Status` bei gemischtem Ergebnis | Präziser im Code. Stammt aus WebDAV (XML-Body), für JSON unüblich; Infinity zeigt vermutlich keinen Unterschied zu `200`. |
| R3: alles oder nichts (`5xx` bei jedem Fehler) | Falsch: Gesendete Befehle lassen sich nicht zurücknehmen; erneutes Senden startet erfolgreiche Picos ein zweites Mal. |

| Code | Bedeutung |
|---|---|
| `200` | Anfrage gültig und abgearbeitet; Ergebnis je Gerät im Body (auch wenn einzelne `error` oder `no_active_run` sind) |
| `400` | ungültige Anfrage (Spec, `device_id`, `act`); nichts gesendet |
| `401` | Token fehlt oder falsch (E); nichts gesendet |
| `503` | Broker nicht verbunden (vor dem Auffächern geprüft) oder DB nicht erreichbar bei `stop`; nichts gesendet |

Teilerfolg ist selten: Die Verbindung müsste mitten im Auffächern abbrechen. Wie das Formular über Infinity `4xx`/`5xx` anzeigt, ist noch zu prüfen (G).

## D. Benutzer und Rechte: MQTT und DB

Die Bridge bekommt am Broker und in der Rohdaten-DB je eine eigene Identität mit genau den Rechten, die sie braucht (wie die übrigen Dienste, ADR 0007). Gelangen ihre Zugangsdaten nach außen, reicht der Schaden nur bis „einzelne Befehle senden, Zustand der Messreihen lesen“.

### D-1: MQTT-Benutzer `cmd-bridge`

| Variante | Tradeoff |
|---|---|
| **D1: eigener Benutzer `cmd-bridge`, `deny` auf `thesis/all/cmd`, keine Leserechte** ✅ | Genau die nötigen Rechte, geprüft. Ein verlorenes Passwort erreicht nur einzelne Picos, nicht alle, und keine Sessions, Annotationen oder Tags. Neue Variable `MQTT_CMD_BRIDGE_PASSWORD`, `mqtt-users` erweitern, ein ACL-Test mehr. |
| D2: Benutzer `laptop` mitbenutzen | Keine Änderung an ADR 0007. Die Bridge hätte `thesis/all/cmd`, Sessions, Annotationen, Tags und liest alles; „Alle = Einzelbefehle“ (B) hinge nur am Code. Zwei Dienste teilen ein Passwort. |
| D3: eigener Benutzer ohne `deny` | Eine Zeile weniger. `+` passt auch auf `all`; die Einschränkung hinge nur an der Prüfung der `device_id` in der Bridge. |

ACL (`infra/mosquitto/acl`):

```
# Befehls-Bridge (docs/adr/0011-befehls-bridge.md): Befehle an einzelne Picos und neue
# Sessions (H).
# + passt auch auf all; deny schließt thesis/all/cmd aus.
user cmd-bridge
topic deny thesis/all/cmd
topic write thesis/+/cmd
topic write thesis/laptop/session
```

**Geprüft (2026-10-18)** mit `eclipse-mosquitto:2.1.2-alpine`, Passwort- und ACL-Datei wie in ADR 0007, Publish per MQTT v5 mit QoS 1 als `cmd-bridge`:

| Reihenfolge in der ACL | `thesis/<id>/cmd` | `thesis/all/cmd` | `thesis/laptop/session` |
|---|---|---|---|
| `deny` vor `write` | erlaubt | abgelehnt (PUBACK 135, „not authorized“) | abgelehnt (135) |
| `write` vor `deny` | erlaubt | abgelehnt | abgelehnt |

`deny` gewinnt unabhängig von der Reihenfolge. In `test_mqtt_acl.py` als Fall aufnehmen.

**PUBACK 16 ist Erfolg:** Ein erlaubter Publish kam im Test mit Reason Code `16` („No matching subscribers“) zurück, weil niemand das Topic abonniert hatte. Die Bridge wertet daher jeden Reason Code **unter 128** als `sent` (MQTT v5: < 0x80 = Erfolg), ab 128 als `error` mit Grund. Im Betrieb hat der Ingestor `thesis/#` abonniert, dank persistenter Session auch während eines Neustarts; Code 16 kommt dann praktisch nur in Tests und in der Entwicklung ohne Ingestor vor. Er sagt deshalb nichts darüber, ob ein Pico den Befehl bekommt; das zeigt erst das Ack.

Weitere Punkte:

- Leserechte braucht die Bridge keine: F1 prüft nicht vorher, C3 liest aus der DB.
- Die `pattern`-Zeilen der Picos gelten auch für `cmd-bridge` (z. B. `thesis/cmd-bridge/data`); wie bei den übrigen Diensten liest diese Topics niemand als Pico-Daten (ADR 0007, B).
- Die Prüfung der `device_id` in der Bridge (C) bleibt als zweite Sicherung.
- `thesis/laptop/session` darf sie schreiben, weil sie neue Sessions anlegt (H). Annotationen und Tags bleiben `laptop` vorbehalten. Der ACL-Test prüft auch diesen Fall (im Test oben war er noch verboten).

### D-2: DB-Rolle `cmd_bridge`

| Variante | Tradeoff |
|---|---|
| **B1: eigene Rolle `cmd_bridge`, `SELECT` nur auf `runs_current`** ✅ | Geringste Rechte: Ein verlorenes Passwort zeigt nur Zustände der Messreihen, nichts aus `raw_messages`. Folgt dem Muster „eine Rolle je Dienst“. Änderungen an mehreren Stellen (unten). |
| B2: `grafana_ro` mitbenutzen | Keine neue Rolle, keine Migration. Die Bridge liest alle Rohdaten; Grafana und Bridge teilen ein Passwort. |

Umsetzung:

| Ort | Änderung |
|---|---|
| `db/raw/bootstrap.sql` | `cmd_bridge` in die Rollenliste; `GRANT CONNECT ON DATABASE … TO … cmd_bridge` |
| neue Migration | `GRANT USAGE ON SCHEMA public TO cmd_bridge; GRANT SELECT ON runs_current TO cmd_bridge;` |
| `src/pipeline/migrate/__init__.py` | Feld `cmd_bridge_password` in `MigrateRawDbSettings`, Eintrag in `role_passwords()` |
| `.env` | `RAW_DB_CMD_BRIDGE_PASSWORD` |

- **Nicht** in die Default Privileges aus `001_base.sql` aufnehmen: Die dort genannten Rollen bekommen `SELECT` auf jede künftige Tabelle; `cmd_bridge` hätte damit wieder Zugriff auf alles.
- `SELECT` auf die View reicht: PostgreSQL prüft den Zugriff auf die Tabellen hinter einer View mit den Rechten ihres Eigentümers (`migrator`), solange sie nicht `security_invoker` ist. Ein Test stellt sicher, dass `cmd_bridge` `runs_current` lesen kann, `runs` und `raw_messages` aber nicht.
- Ändert sich `runs_current` später (`CREATE OR REPLACE VIEW`), bleiben die Rechte erhalten; nach `DROP VIEW` + `CREATE VIEW` muss die Migration das `GRANT` wiederholen.

## E. Absicherung des HTTP-Endpunkts: über eine Grafana-Datenquelle

Grafana lauscht nur auf `127.0.0.1:3000`; der Browser läuft also auf dem Host. Die Anfrage geht direkt vom Browser zur Bridge, oder über das Backend von Grafana.

| Variante | Tradeoff |
|---|---|
| E1: Bridge nur auf `127.0.0.1`, ohne Anmeldung, CORS nur für `http://localhost:3000` | Einfachste Lösung, gleiche Annahme wie Grafana und Prometheus. Jedes Programm auf dem Host kann Befehle senden. |
| E2: wie E1, plus festes Token im Header | Verhindert Zufallsaufrufe. Das Token steht im Dashboard-JSON und ist für jeden Betrachter lesbar; Schutz nur gegen Versehen. |
| **E3: Anfrage über eine Grafana-Datenquelle (Infinity) mit Token als Secret** ✅ | Token bleibt im Grafana-Backend, kein CORS; `allowedHosts` begrenzt die Ziele der Datenquelle. **Unter 13.0.2 geprüft** (G). Ein Plugin mehr; der Payload muss doppelt kodiert werden (G). |
| E4: Bridge prüft die Grafana-Sitzung bzw. Rolle (z. B. nur Editor) | Feinste Kontrolle. Aufwendig (Grafana-API abfragen oder Auth-Proxy). |

Gewählt, weil nur E3 die Bridge ganz vom Host fernhält: Grafana erreicht sie über das Compose-Netz, Browser und andere Programme auf dem Host gar nicht. Bei E1, E2 und E4 braucht die Bridge einen Host-Port, und der Schutz hängt an CORS und der Prüfung des Content-Type (sonst kann jede im Browser geöffnete Webseite Befehle an `localhost` schicken). E4 lohnt erst mit mehreren Grafana-Konten; derzeit gibt es nur `GRAFANA_ADMIN_USER`.

Folgen:

- **Kein Host-Port** für `cmd-bridge`; erreichbar nur im Compose-Netz unter `http://cmd-bridge:<port>`.
- **Token** `CMD_BRIDGE_TOKEN` in `.env` (mindestens so lang wie die übrigen Geheimnisse). Grafana bekommt es als Umgebungsvariable und setzt es in der provisionierten Datenquelle (`infra/grafana/provisioning/datasources/`) als `secureJsonData.httpHeaderValue1` mit `jsonData.httpHeaderName1: Authorization`, wie die DB-Passwörter dort. Die Bridge vergleicht `Bearer <token>` in konstanter Zeit (`hmac.compare_digest`) und antwortet sonst `401`, ohne etwas zu senden.
- `jsonData.allowedHosts: ["http://cmd-bridge:<port>"]` begrenzt die Datenquelle auf die Bridge.
- **Kein CORS** in der Bridge.
- **Wer senden darf:** jeder, der in Grafana angemeldet ist. Grafana OSS kennt keine Rechte je Datenquelle; auch über *Explore* lässt sich die Datenquelle abfragen. Die Bridge prüft deshalb jede Anfrage selbst (C) und verlässt sich nicht auf das Formular.
- **Payload** im Formular mit `payloadMode: custom` und doppelter Kodierung (G).
- Ein Plugin mehr: `yesoreyeram-infinity-datasource@4.1.1`, fest in `GF_PLUGINS_PREINSTALL_SYNC`.
- Die Laptop-CLI ist nicht betroffen; sie sendet weiter direkt per MQTT.

## F. Offline-Picos: Message Expiry, immer senden

Befehle werden nicht retained gesendet. Ob ein offline Pico einen Befehl später doch bekommt, hängt an seiner Session: Mit persistenter Session (`clean_session=false`) und QoS-1-Abo hält Mosquitto den Befehl vor und stellt ihn beim Reconnect zu, bis zu `persistent_client_expiration` (7 Tage, ADR 0006) später. Das Problem ist aus `plan-simulator.md` bekannt; der Simulator verbindet standardmäßig persistent (`--clean-session` schaltet ab). Wie die Firmware verbindet, legt bisher kein Vertrag fest (ADR 0007, G nennt nur Anmeldung, Client-ID und Last Will); das Firmware-Repo liegt nicht hier.

**Geprüft (2026-10-18)** mit `eclipse-mosquitto:2.1.2-alpine` und den Broker-Einstellungen aus `mosquitto.conf`: Pico als MQTT-3.1.1-Client mit persistenter Session und QoS-1-Abo auf `thesis/a/cmd`, offline; drei Befehle per MQTT v5; 6 s später wieder online.

| Befehl | zugestellt? |
|---|---|
| ohne Message Expiry | **ja, verspätet** |
| Message Expiry 3 s | nein, vom Broker verworfen |
| Message Expiry 600 s | ja (innerhalb der Frist) |
| (derselbe Pico mit Clean Session) | nein, nichts vorgehalten |

Message Expiry (MQTT v5, gesetzt vom Sender) wirkt also auch für Picos mit MQTT 3.1.1.

Eine Prüfung vor dem Senden (F2, F3) erkennt einen eben verlorenen Pico nicht: Der Broker hält ihn bis zum 1,5-fachen Keepalive (Simulator: 30 s → 45 s) für verbunden und nimmt den Befehl in die Session.

F zerfällt in zwei Fragen: wie ein Befehl nicht verspätet ankommt (F-a), und ob die Bridge vorher prüft, ob ein Pico online ist (F-b).

### F-a: verspätete Zustellung

| Variante | Tradeoff |
|---|---|
| **S1: Message Expiry auf jedem Befehl** ✅ | Nur in der Pipeline, keine Änderung an Firmware oder Spec; geprüft (oben). Kurze WLAN-Abbrüche bleiben abgedeckt. Der Wert muss passen; die Firmware selbst weiß weiterhin nicht, ob ein Befehl frisch ist. |
| S2: Picos mit Clean Session | Nie etwas vorgehalten. Befehle während eines kurzen WLAN-Abbruchs gehen verloren; Firmware-Änderung und Eintrag im Vertrag. |
| S3: Firmware verwirft alte Befehle anhand `ts` | Unabhängig vom Broker. Braucht eine synchronisierte Uhr (vor dem ersten NTP-Abgleich nicht entscheidbar); neue Regel in `datenspec`. Bleibt als spätere zweite Sicherung möglich. |

**Gilt für alle Absender:** Die Bridge und die Laptop-CLI setzen die Expiry über den gemeinsamen Code zum Bauen und Senden von Befehlen (`src/pipeline/control/`), auch für `thesis/all/cmd`. Beide senden dafür mit MQTT v5 (`MessageExpiryInterval` in den Publish-Properties); die Bridge tut das ohnehin (C).

**Wert (Vorschlag): 60 s**, einstellbar über `CMD_EXPIRY_S` in `.env`.

| Überlegung | Folgerung |
|---|---|
| Ein eben verlorener Pico gilt bis 1,5 × Keepalive als verbunden (Simulator 30 s → 45 s); der Befehl liegt in dieser Zeit schon in seiner Session. | Unter ~45 s würde ein Befehl oft schon verworfen, bevor der Broker den Abbruch überhaupt bemerkt. |
| Ein Pico mit kurzem WLAN-Abbruch braucht für WLAN, DHCP und MQTT-Verbindung einige Sekunden bis ~20 s (geschätzt, nicht gemessen). | 60 s deckt Abbruch und Wiederverbindung meist ab. |
| Gemeinsam gestartete Messreihen (`session`) sollen ungefähr gleichzeitig beginnen. | Mehr als etwa eine Minute Versatz wäre ein anderes Experiment; dann lieber nicht starten und neu senden. |
| Die Oberfläche zeigt „kein Ack“. | Nach Ablauf der Expiry plus Puls (z. B. 90 s) gilt ein Befehl ohne Ack als **nicht ausgeführt**; neu senden ist dann sicher, weil der alte nicht mehr zugestellt wird. |

Der Keepalive der Firmware ist nicht bekannt (nur der des Simulators). Ist er deutlich größer als 30 s, muss die Expiry mitwachsen (≥ 1,5 × Keepalive + Wiederverbindung).

### F-b: Prüfung vor dem Senden

| Variante | Tradeoff |
|---|---|
| **F1: immer senden** ✅ | Einfach, keine Leserechte und keine DB-Rolle. Mit S1 bekommt ein offline Pico den Befehl nicht verspätet; er antwortet nur nicht, und das fehlende Ack zeigt es. |
| F2: vorher prüfen über retained `thesis/+/status` (Bridge abonniert) | Aktuell ohne DB-Zugang; Leserecht in der ACL nötig. Antwort `skipped_offline` je Gerät. Erkennt eben verlorene Picos nicht. |
| F3: vorher prüfen über `device_status` in der Rohdaten-DB | Gleiche Quelle wie das Dashboard. Lesende DB-Rolle für die Bridge; Verzögerung bis zur Verarbeitung durch den `processor`. |

Folgen von F1:

- Die Bridge braucht keine Leserechte am Broker. DB-Zugang hat sie nur lesend für den Stopp (C-1), nicht für eine Prüfung vor dem Senden.
- `status` je Gerät in der Antwort (C) bleibt `sent` bzw. ein Fehler beim Publish; `skipped_offline` entfällt.
- Ob ein Pico offline war, zeigt die Tabelle neben dem Formular: Status aus `device_status` und je `cmd_id` „wartet“ (bis 90 s), „ok“/„rejected“/„error“ aus `command_acks` oder „kein Ack“.

## G. Bedienelement in Grafana: Business Forms

| Variante | Tradeoff |
|---|---|
| G1: Canvas-Panel mit Button-Element (eingebaut) | Kein Plugin. Parameter (`dur`, `profile`) nur über weitere Dashboard-Variablen; nicht geprüft. |
| **G2: Business Forms (Volkov Labs)** ✅ | Formular mit Mehrfachauswahl aus einer Abfrage, Feldern für `dur`, `profile` sowie Titel und Art einer neuen Session (H) und Senden-Knopf; sendet direkt per HTTP oder über eine Datenquelle (E3). Plugin muss provisioniert werden. |

Gewählt, weil ein Start Parameter braucht (`dur`, `profile`, ggf. `session`) und ein Formular sie zusammen mit der Geräteauswahl abschickt.

**Geprüft (2026-10-18)** in einem Wegwerf-Container `grafana/grafana-oss:13.0.2` (nicht im Stack) mit einem Echo-Server an Stelle der Bridge:

| Prüfpunkt | Ergebnis |
|---|---|
| Installation | `GF_PLUGINS_PREINSTALL_SYNC=volkovlabs-form-panel@6.3.5` installiert beim Start; Signatur gültig (community). `plugin.json` verlangt Grafana `>=12.3.0`; die Angabe „11.x und 12.x“ in der Doku ist veraltet. |
| Darstellung | Panel lädt ohne Fehler in der Browser-Konsole. |
| Geräteliste aus Abfrage | Mehrfachauswahl mit `optionsSource: Query` zeigt die Werte einer Spalte `device_id` (hier aus TestData-CSV). Neue Zeilen erscheinen ohne Änderung am Dashboard. |
| Direkt (`update.method: POST`) | Browser schickt CORS-Preflight (`OPTIONS`) und dann `{"devices": [...], "act": "start", "dur": 600, "profile": ""}`; die Bridge muss also CORS beantworten. Leere Textfelder kommen als `""`, nicht `null`. |
| Über Datenquelle (`update.method: datasource`, Infinity 4.1.1) | Anfrage kommt vom Grafana-Backend (`Go-http-client`) mit `Authorization: Bearer …` aus dem Secret der Datenquelle. Das Token steht weder in der Seite noch in der Datenquellen-API (`secureJsonFields`). |
| Payload über Datenquelle | Business Forms setzt `${payload}` als Text in das JSON der Abfrage ein und parst es danach. Ein Objekt wird zu `[object Object]`, ein JSON-Text bricht das JSON. Funktioniert mit `payloadMode: custom` und doppelter Kodierung: `return JSON.stringify(JSON.stringify(payload)).slice(1, -1);` |

**Geprüft im Stack (2026-10-18)**, Wegwerf-Container (TimescaleDB, Mosquitto, `migrate`, Ingestor, `processor`, `cmd-bridge`, Grafana 13.0.2 mit Provisionierung als Datei) und drei simulierte Picos (`picosim listen`), Formular im Browser bedient:

| Fall | Ergebnis |
|---|---|
| Start an zwei Picos mit neuer Session | Session und zwei Befehle gesendet, beide Acks `ok`, Messreihen `running` mit `session_id` |
| Stopp an dieselben Picos | Run-Nummer aus `runs_current`, Acks `ok`, Messreihen `finished`/`manual` |
| ungültiges Profil (`400`) | ohne eigenen Update-Code: **„Values updated successfully“**, obwohl nichts gesendet wurde; mit Update-Code (unten): Fehlermeldung |
| Stopp ohne laufende Messreihe | `200` mit `no_active_run`, Warnung „0 gesendet, 1 ohne laufende Messreihe“ |
| Broker gestoppt (`503`) | Fehlermeldung „Broker oder Rohdaten-DB nicht erreichbar“ |
| Aktualisieren des Dashboards | Werte im Formular bleiben erhalten |

Folgerungen für das Formular:

- **Update-Code nötig:** Über eine Datenquelle wirft Business Forms bei `4xx`/`5xx` keinen Fehler, sondern übergibt eine `DataQueryResponse` mit `error`; der Standard-Code meldet jede Antwort als Erfolg. Der Update-Code im Dashboard wertet `error` und `meta.custom.responseCodeFromServer` aus und zählt bei `200` die Ergebnisse je Gerät (`root_selector: results`).
- **Kein Fehlertext der Bridge im Formular:** Infinity reicht bei `4xx`/`5xx` nur den Status weiter, nicht den Body. Das Formular nennt daher nur die Art des Fehlers; die Einzelheiten (Feld und Regel) stehen im Log von `cmd-bridge`.
- **„Senden“ erst nach einer Änderung:** Business Forms sperrt den Knopf, bis ein Wert vom zuletzt gesendeten abweicht (`updateEnabled: auto`). Denselben Befehl erneut zu senden, z. B. nach „kein Ack“, braucht eine Änderung im Formular oder ein Neuladen der Seite.

Installation im Stack: `GF_PLUGINS_PREINSTALL_SYNC` mit festen Versionen (`volkovlabs-form-panel@6.3.5`, ggf. `yesoreyeram-infinity-datasource@4.1.1`), Dashboard unter `infra/grafana/dashboards/`, Datenquelle unter `infra/grafana/provisioning/`.

Die Geräteliste kommt aus einer Abfrage auf die Rohdaten-DB (`SELECT device_id FROM devices ORDER BY 1` oder nur `online`), entweder direkt als Optionen des Formularfelds (geprüft) oder über eine Dashboard-Variable `$device`. Daneben zeigt eine Tabelle je Gerät Status, letzte Messreihe und das jüngste Ack (`commands` ⋈ `command_acks` über `cmd_id`).

## H. Sessions: die Bridge legt auf Wunsch eine neue an

Ein gemeinsamer Start mehrerer Picos gehört zu einer `session` (Titel, `variety`: `normal`, `calibration`, `functional`, `flowrate`). Sessions legte bisher nur `laptop` an (`thesis/laptop/session`); die Laptop-CLI gibt es aber noch nicht (`src/pipeline/control/` ist leer).

| Variante | Tradeoff |
|---|---|
| H1: bestehende Session auswählen (Auswahlfeld aus `sessions`) | Bridge bleibt bei `cmd`, ACL unverändert. Sessions müssen anderswo entstehen; die CLI fehlt noch. |
| **H2: Bridge legt auf Wunsch eine neue Session an** ✅ | Ein Klick in Grafana für ein ganzes Experiment; `SessionMessage` aus der Spec. Schreibrecht auf `thesis/laptop/session` (D-1), mehr Felder im Formular. |
| H1 + H2 kombiniert | Deckt auch das Nachstarten in eine laufende Session ab. Meiste Formularlogik, `showIf` ungeprüft. |
| H3: keine Session aus Grafana | Kein Aufwand. Zusammengehörige Starts nur über die Zeit erkennbar. |

Ablauf bei `act: start` mit `new_session`:

1. `title` (nicht leer) und `variety` gegen `SessionMessage` bzw. `SessionVariety` prüfen; ungültig → `400`, nichts gesendet.
2. Session-UUID und `ts` erzeugen, `SessionMessage` auf `thesis/laptop/session` publizieren (QoS 1, nicht retained, **ohne** Message Expiry: kein Befehl, und der Ingestor verliert sie dank persistenter Session nicht).
3. Schlägt das fehl (Reason Code ≥ 128 oder keine Verbindung) → `503`, **kein** Befehl gesendet. So zeigt keine Messreihe auf eine Session, die nie ankommt.
4. Danach die Start-Befehle mit `session` = neue UUID; die Antwort nennt `session_id`.

Folgen:

- **Reihenfolge unkritisch:** Kommt ein `run` mit unbekannter `session_id` vor der Session an, legt der `processor` einen Platzhalter an, bis die `session`-Nachricht eintrifft (architecture §4.4).
- **Kein Anschluss an eine bestehende Session** aus Grafana: Jeder Start mit `new_session` beginnt eine neue, ohne `new_session` ist `session = null`. Einen Pico nachträglich in eine laufende Session zu starten, geht nur über die CLI, sobald es sie gibt. H1 lässt sich später ergänzen (zusätzliches Feld `session` mit UUID), ohne die Schnittstelle zu brechen.
- **Formular:** Felder „Titel“ und „Art“ (Auswahl der vier Werte) im Start-Formular; leerer Titel bedeutet keine Session. Die Payload-Funktion (G) baut daraus `new_session` oder `null`.
- **Session ohne Messreihe:** Lehnen alle Picos den Start ab oder antwortet keiner, bleibt eine leere Session zurück. Sie stört die Auswertung nicht, ist aber in Grafana sichtbar.

## Aufbau (umgesetzt)

| Ort | Inhalt |
|---|---|
| `src/pipeline/control/commands.py` | gemeinsam für Bridge und CLI: `new_start`, `new_stop`, `new_session` (UUID, `ts`, Prüfung gegen `CmdStart`/`CmdStop`/`SessionMessage`, leerer Titel abgewiesen), `cmd_topic` (nur `device_id` oder `all`) |
| `src/pipeline/control/publisher.py` | `CommandPublisher`: paho, MQTT v5, QoS 1, nie retained; Befehle mit `MessageExpiryInterval` = `CMD_EXPIRY_S` (Standard 60), Sessions ohne; wartet auf das PUBACK (höchstens `CMD_PUBLISH_TIMEOUT_S` = 5 s), Reason Code < 128 = gesendet |
| `src/pipeline/cmd_bridge/` | `service.py` (Ablauf ohne HTTP), `app.py` (FastAPI, nur `POST /commands`, ohne OpenAPI-Seiten), `runs.py` (Abfrage auf `runs_current`, eine Verbindung je Stopp), `metrics.py`, `__main__.py` (uvicorn) |
| `compose.yaml` | Dienst `cmd-bridge` auf dem Pipeline-Image, ohne Host-Port, HTTP auf `8080`, Metriken auf `8000` (in `prometheus.yml`); Grafana mit `GF_PLUGINS_PREINSTALL_SYNC` und `CMD_BRIDGE_TOKEN` |
| `infra/mosquitto/acl`, `common/mqtt_auth.py` | Benutzer `cmd-bridge` wie in D-1; Passwort `MQTT_CMD_BRIDGE_PASSWORD` (`-` im Namen wird `_`) |
| `db/raw/bootstrap.sql`, `007_cmd_bridge.sql`, `migrate` | Rolle `cmd_bridge` wie in D-2, Passwort `RAW_DB_CMD_BRIDGE_PASSWORD` |
| `infra/grafana/provisioning/datasources/` | Datenquelle `cmd-bridge` (Infinity, Token als `secureJsonData`, `allowedHosts`) |
| `infra/grafana/dashboards/befehle.json` | Dashboard „Befehle“: Formular (G, H), Tabelle „Picos“ (Status, jüngste Messreihe, letztes Ack), Tabelle „Befehle und Acks“ (`wartet` bis 90 s, dann `kein Ack`) |

Metriken (ADR 0005): `pipeline_cmd_requests_total{status}` (HTTP-Status), `pipeline_cmd_commands_total{act, result}` (`sent`, `no_active_run`, `error`), `pipeline_cmd_sessions_total{result}`, `pipeline_cmd_mqtt_connected`.

Einzelheiten, die beim Umsetzen festgelegt wurden:

- **Antwort je Gerät** zusätzlich mit `reason` (bei `error` der Grund, sonst `null`). Fehlerantworten (`400`/`401`/`503`) als `{"error": …, "details": […]}`; `details` nennt Feld und Regel, nie den eingegebenen Wert.
- **Strenge Prüfung:** unbekannte Felder, doppelte Geräte, `dur` als Text oder Kommazahl, `profile: ""` und bei `stop` gesetzte `dur`/`profile`/`new_session` sind `400`. Leere Felder macht die Payload-Funktion des Formulars zu `null`.
- **Token** mindestens 16 Zeichen (`CMD_BRIDGE_TOKEN`), Vergleich mit `hmac.compare_digest`. Der Body wird erst nach dem Token gelesen: ohne gültiges Token immer `401`, nie `400`.
- **Beenden:** uvicorn fängt SIGTERM, beendet laufende Anfragen und trennt dann vom Broker; Exit-Code 0 wie bei den übrigen Diensten.
- **Kein PUBACK** innerhalb von 5 s oder Verbindungsabbruch mitten im Auffächern → `error` für dieses Gerät. paho behält eine solche Nachricht und sendet sie nach dem Wiederverbinden erneut; die Message Expiry zählt erst ab dem Broker. Ein Befehl mit `error` kann also doch noch ankommen (Teilerfolg, C-2: selten); das zeigt die Ack-Tabelle.
- **Dashboard ohne automatische Aktualisierung:** Manuelles Aktualisieren lässt das Formular unverändert (geprüft, G); die automatische ist nicht geprüft. Nach dem Senden lädt der Update-Code die Tabellen nach 2 s selbst neu.

Geprüft (2026-10-18): Unit-Tests (Prüfung, Auffächerung, Stopp, Status-Codes, Token), Integrationstests gegen Mosquitto 2.1.2 und TimescaleDB (ACL `cmd-bridge`, Rechte von `cmd_bridge` inkl. „nicht in den Default Privileges“, Message Expiry beim Abonnenten, PUBACK 16 = gesendet, `thesis/all/cmd` → 135, Dienst als Subprozess mit Start + Session und Stopp). Provisionierung in einem Wegwerf-Container `grafana-oss:13.0.2`: beide Plugins in den festen Versionen installiert, Datenquelle mit `secureJsonFields.httpHeaderValue1`, Dashboard mit Form-Panel geladen. Formular im Stack siehe G.

## Offene Punkte

- Wert der Expiry bestätigen und mit dem Keepalive der Firmware abgleichen (F).
- Nach Annahme: architecture.md §4.3 und ADR 0007, B mit **(angepasst durch ADR 0011)** markieren.
