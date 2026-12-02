# ADR 0010: Zeitserver für die Picos

Stand: 2026-10-12, ergänzt 2026-11-17 (alte PID-Datei nach hartem Stopp, siehe Folgen)
Status: angenommen und umgesetzt, mit offenen Punkten (siehe Ende)

Legt fest, woher die Picos ihre Zeit bekommen. Grundlage: [`architecture.md`](../architecture.md) §4.2 (lokaler NTP-Server, `ts` in ganzen Sekunden, Korrektur in der Auswertung), [ADR 0008](0008-backup.md) (Host ist ein Mac mit OrbStack, später evtl. Windows). Bisher stand in §4.2 „chrony direkt auf dem Host, nicht im Container“; umgesetzt war nichts (`infra/chrony/` war leer). Ohne Zeitserver bleibt `ts` beim Pico `null`, und die Pipeline schätzt die Zeit aus `ts_received − up`; bei reinen SD-Daten liegt diese Schätzung um die Zeit bis zum Import daneben.

Punkte in anderen Dokumenten, die sich dadurch ändern, sind dort mit **(angepasst durch ADR 0010)** markiert.

## Überblick

| Bereich | Entscheidung |
|---|---|
| Ort | Compose-Dienst `chrony`, startet mit `uv run tools/dev.py up` |
| Uhr der Docker-VM | chronyd mit `-x`: stellt sie nie, misst aber ihre Abweichung und liefert die korrigierte Zeit aus |
| Quellen | optional per `NTP_UPSTREAM`, Standard PTB (`ptbtime1–3.ptb.de`); `off` = ohne Internet |
| Ohne Quelle | `local stratum 10` ohne `activate`: antwortet immer, notfalls mit der Uhr des Hosts |
| Zugriff | `allow all`, UDP 123 auf allen Schnittstellen des Hosts |
| Betrieb | Der Host darf während Messungen **nicht schlafen** |

## A. Ort des Zeitservers

| Variante | Tradeoff |
|---|---|
| A1: chrony auf dem Mac, nur Server | Uhr des Macs, die `timed` hält; läuft unabhängig vom Stack. chrony weiß nichts über deren Güte und meldet immer Stratum 10. Installation, launchd und Firewall außerhalb des Repos; unter Windows anderes Werkzeug (`w32time`). |
| A2: chrony auf dem Mac, Client und Server | Wie A1, aber chrony steuert die Uhr selbst und kennt seinen Fehler. `timed` muss aus, zwei Regler an einer Uhr gehen nicht. Größter Eingriff ins System. |
| **B: Compose-Dienst mit `-x` und optionalem Internet** ✅ | Vollständig im Repo, startet mit `up`, testbar wie die übrigen Dienste, gleich unter Windows. Hängt an der Uhr der Docker-VM, die im Ruhezustand steht (D); Zeit gibt es nur, solange der Stack läuft. |
| C: Router als NTP-Server | Kein Aufwand, unabhängig vom Mac. Nur mit passendem Router, Verhalten ohne Internet je nach Modell. |
| D: eigenes Gerät im Messnetz | Unabhängig von Host und Router, mit RTC-Modul auch lange offline. Zusätzliche Hardware und Pflege. |
| E: öffentlicher NTP direkt vom Pico | Kein Aufwand. Widerspricht „Picos brauchen kein Internet“; DNS auf dem Pico. |

`-x` ist der Kern von B: chrony trennt die Systemuhr von seiner internen NTP-Uhr (bester Schätzwert der wahren Zeit) und liefert Clients die NTP-Uhr aus. Ohne `-x` bräuchte der Container `CAP_SYS_TIME` und würde die VM-Uhr gegen die Synchronisation von OrbStack stellen. `makestep` wirkt mit `-x` nicht.

## B. Quellen: optional, Standard PTB

| Variante | Tradeoff |
|---|---|
| **`NTP_UPSTREAM` in `.env`, Standard `ptbtime1.ptb.de ptbtime2.ptb.de ptbtime3.ptb.de`** ✅ | Drei Server derselben Stelle (Physikalisch-Technische Bundesanstalt, gesetzliche Zeit in Deutschland, in der Thesis zitierbar); drei Quellen erlauben chrony eine Mehrheitsentscheidung. `off` schaltet ab, beliebige andere Server möglich (z. B. `pool.ntp.org`). |
| `pool.ntp.org` als Standard | Freiwillige Server, wechselnde Qualität; im Test meldete chrony einzelne als „falseticker“. |
| fest ohne Internet | Picos bekommen nur die Uhr des Hosts; deren Fehler wäre unbekannt. |

`start.sh` schreibt jede Quelle als `pool <name> iburst` an die Konfiguration (wie `MQTT_PERSISTENCE` bei Mosquitto) und lässt nur Hostnamen und IP-Adressen zu. Der Standard steht in `compose.yaml` und `start.sh`.

## C. Rückfall ohne Quelle: `local stratum 10`

| Variante | Tradeoff |
|---|---|
| **`local stratum 10`** ✅ | Antwortet immer: ohne Internet mit der Uhr des Hosts als Stratum 10. Nach jedem Start rund eine Minute Stratum 10, bis die Quellen ausgewählt sind (gemessen: 60–70 s). |
| `local stratum 10 activate 0.5` | Kein Stratum 10 nach dem Start, aber ohne Internet seit dem Start **nie** eine Antwort. Widerspricht „optional“. |
| kein `local` | Ohne Quelle antwortet chrony mit Stratum 16 (nicht synchronisiert); ob die Firmware das ablehnt, ist offen. |

`waitsynced`/`waitunsynced` aus der aktuellen chrony-Doku kennt chrony 4.6.1 (Alpine 3.22) nicht.

## D. Ruhezustand des Hosts: verboten während Messungen

Gemessen am 2026-10-12 auf dem Mac mit OrbStack 2.2.4 (Container wie B, Abfragen alle 2 s vom Mac aus, Vergleich mit `ptbtime1.ptb.de`):

| Phase | Container gegen PTB | Stratum |
|---|---|---|
| Normalbetrieb, 299 Abfragen über 10 min | Mittel +0,3 ms, Std 2,8 ms (fast ganz Streuung der Internet-Abfrage; lokal 0,9 ms) | 2–3 |
| Uhr der VM im Normalbetrieb | geht 2,3 → 3,3 ms nach in 10 min (≈ 1,7 ppm), chrony rechnet das heraus | – |
| Nach 30 s Ruhezustand, 13 s lang | **−26,5 s** | **2** |
| danach, bis zum nächsten Schlaf | +216 ms | 10 |
| Während des Schlafs (auch kurzes Aufwachen des Macs) | keine Antwort | – |
| Nach 15 min Ruhezustand | −10 … +61 ms, dann Uhr des Macs (~40 ms neben PTB, bis `timed` korrigiert) | 10, nach 1 min noch nicht zurück |

Die VM steht im Ruhezustand, ihre Uhr läuft nicht weiter. Bis OrbStack sie stellt oder chrony bei der nächsten Abfrage seiner Quellen den Fehler bemerkt, liefert chrony die falsche Zeit **mit Stratum 2** aus. Ein Pico, der in diesem Fenster synchronisiert, übernimmt sie als gültig; die Korrektur in der Auswertung würde den Fehler als Drift des Picos verbuchen. Eine fehlende Antwort wäre harmlos (der Pico läuft mit seiner Uhr weiter). Beim zweiten Aufwachen stellte OrbStack die Uhr sofort, beim ersten nicht; wovon das abhängt, ist offen.

Entscheidung: Der Host schläft während Messungen nicht. Das braucht ohnehin der MQTT-Weg (Broker, Ingestor). Mittel unter macOS: `caffeinate -is` im Terminal am Netzteil oder die Energieeinstellung, die den Ruhezustand am Netzteil verhindert; zugeklappt schläft ein MacBook ohne externen Bildschirm trotzdem.

Verworfen, weil sie die Ursache nicht beseitigen: kürzere Abfrage der Quellen (`minpoll`/`maxpoll` 4 = 16 s; verkleinert nur das Fenster, Pool-Betreiber wünschen ≥ 64 s), ein Wächter, der chrony nach einem Sprung neu startet (eigener Code, erkennt den ersten Fall nicht).

## E. Netz und Zugriff

Gemessen mit OrbStack: Port-Mapping `123:123/udp` und `network_mode: host` sind beide über die LAN-IP des Macs erreichbar; chrony sieht als Absender aber nie den Client, sondern `192.168.215.1` (docker0-Gateway) bzw. `127.0.0.1`. Daher:

- Port-Mapping (wie Mosquitto), `network_mode: host` bringt nichts.
- `allow all`, keine Einschränkung nach Subnetz; wer abfragen darf, regeln Netz und Firewall des Hosts.
- kein `ratelimit`: Es würde alle Picos gemeinsam drosseln.
- `cmdport 0`: keine Steuerbefehle über das Netz, `chronyc` im Container nutzt den Unix-Socket.

## Umsetzung

| Datei | Inhalt |
|---|---|
| `infra/chrony/Dockerfile` | `alpine:3.22.6` mit `chrony~4.6` |
| `infra/chrony/chrony.conf` | `allow all`, `local stratum 10`, `driftfile` (Volume `chrony-data`), `cmdport 0` |
| `infra/chrony/start.sh` | hängt die Quellen aus `NTP_UPSTREAM` an, prüft die Einträge, löscht eine alte PID-Datei, startet `chronyd -d -x` |
| `compose.yaml` | Dienst `chrony`: Port 123/udp, Healthcheck `chronyc -n tracking` (antwortet chronyd? nicht: ist es abgeglichen?) |
| `tests/integration/test_chrony.py` | Antwort ohne Internet (Stratum 10), Rückfall bei nicht erreichbaren Quellen, Healthcheck, Ablehnung ungültiger `NTP_UPSTREAM` |

## Folgen

- Steht der Stack, gibt es keine Zeit. Ein bereits synchronisierter Pico läuft mit seiner Uhr weiter; `ts = null` bekommt nur ein Pico, der in dieser Zeit bootet. Nach einem Neustart von OrbStack startet `chrony` von selbst (`unless-stopped`), nach einem ausdrücklichen Stopp nicht.
- Wird chronyd hart beendet (Neustart von OrbStack oder des Macs), bleibt `/run/chrony/chronyd.pid` mit Inhalt `1` in der Schreibschicht des Containers liegen; `unless-stopped` startet denselben Container neu, nicht einen frischen. chronyd läuft selbst als PID 1, hält sich deshalb für eine zweite Instanz und beendet sich bei jedem Start („Another chronyd may already be running (pid=1)“). Aufgefallen am 2026-11-17: 22 Neustarts, keine Zeit für die Picos, der Healthcheck kam nie zum Zug. Seitdem löscht `start.sh` die Datei vor dem Start; das ist sicher, weil chronyd im Container nur über `start.sh` läuft.
- Ohne Internet liefert der Dienst die Uhr des Hosts samt Drift der VM (≈ 1,7 ppm gemessen) unkorrigiert. Für `ts` in ganzen Sekunden reicht das; die Fehlerbetrachtung der Thesis muss es nennen.
- Mit Internet ist die Abweichung der Host-Uhr ein Messwert: `chronyc tracking` („System time“).
- Die Picos brauchen die IP des Hosts als NTP-Server (MicroPython kennt kein mDNS); der Host braucht dafür eine feste Adresse im Messnetz.

## Offene Punkte

- **Test aus dem LAN:** bisher nur vom Mac selbst über seine LAN-IP abgefragt; eine Abfrage von einem anderen Gerät (Handy mit NTP-App, später ein Pico) steht aus, ebenso die Firewall von macOS für eingehendes UDP 123.
- **Firmware:** wertet sie Stratum bzw. Leap-Indicator aus, und wie verhält sie sich ohne Antwort? (Schema-Repo bzw. Firmware.)
- **Zeitstempel der Pipeline:** Dieselbe VM-Uhr stempelt `ts_received` im Ingestor. Nach einem Ruhezustand ist sie für einige Sekunden falsch; das betrifft den Anker eines Boots (`ts_received − up`), wenn ein Pico genau dann seine erste Nachricht schickt.
- **Sichtbarkeit in Grafana:** Die Seite der Picos zeigt das Dashboard „Zeitsynchronisation“ (`infra/grafana/dashboards/zeitsynchronisation.json`, 2026-10-12), dazu die Regel „Pico ohne Zeitsynchronisation“ (`alerting/zeit.yaml`: > 45 min seit der letzten Synchronisation, 5 min lang). Stratum, Versatz und Rückfallbetrieb des Zeitservers selbst fehlen bewusst (kein `chrony_exporter`, 2026-10-12); nur per `chronyc` im Container.
- **Windows:** dort läuft Docker in WSL2, deren Uhr nach dem Ruhezustand ähnlich springen kann; mit Internet rechnet chrony das heraus, der Ruhezustand ist dort genauso zu vermeiden.
- **Namen** (`chrony`, `NTP_UPSTREAM`, `chrony-data`) sind Vorschläge.
