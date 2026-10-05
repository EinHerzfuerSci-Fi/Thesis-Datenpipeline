#!/bin/sh
# Startet Mosquitto mit Persistenz und Zugriffsschutz aus Umgebungsvariablen
# (docs/adr/0006-mqtt-ingest.md, I9; docs/adr/0007-mqtt-zugriff.md).
#
# Mosquitto kennt keine Umgebungsvariablen in der Konfiguration. Deshalb ändert dieses
# Skript eine Kopie von mosquitto.conf:
#
# MQTT_PERSISTENCE
#   sqlite    SQLite-Plugin, schreibt Änderungen laufend (Standard alle 5 s); Standard
#   snapshot  klassische Persistenz, kompletter Schnappschuss alle autosave_interval
#   none      keine Persistenz (schnelle lokale Läufe)
#   Die beiden Persistenz-Arten nutzen verschiedene Dateien im Volume; ein Wechsel
#   übernimmt keine Sessions.
#
# MQTT_AUTH
#   on        Anmeldung mit Passwort (/mosquitto/auth/passwd) und ACLs
#             (/mosquitto/config/acl); Standard
#   off       ohne Anmeldung, jeder darf alles (Simulator, Fehlersuche); mit Warnung
set -eu

base=/mosquitto/config/mosquitto.conf
conf=/tmp/mosquitto.conf
persistence="${MQTT_PERSISTENCE:-sqlite}"
auth="${MQTT_AUTH:-on}"

cp "$base" "$conf"

case "$persistence" in
    sqlite)
        cat >>"$conf" <<'EOF'

# Persistenz: SQLite-Plugin (MQTT_PERSISTENCE=sqlite)
persistence_location /mosquitto/data/
global_plugin /usr/lib/mosquitto_persist_sqlite.so
EOF
        ;;
    snapshot)
        cat >>"$conf" <<'EOF'

# Persistenz: Schnappschuss (MQTT_PERSISTENCE=snapshot)
persistence true
persistence_location /mosquitto/data/
EOF
        ;;
    none) ;;
    *)
        echo "MQTT_PERSISTENCE=$persistence ist unbekannt (erlaubt: sqlite, snapshot, none)" >&2
        exit 1
        ;;
esac

case "$auth" in
    on)
        if [ ! -s /mosquitto/auth/passwd ]; then
            echo "MQTT_AUTH=on, aber /mosquitto/auth/passwd fehlt oder ist leer." >&2
            echo "Erzeugen mit: uv run tools/dev.py mqtt-users" >&2
            exit 1
        fi
        # Mosquitto verlangt, dass nur sein Benutzer die Dateien lesen kann; die
        # eingebundenen Dateien gehören dem Benutzer des Hosts.
        install -o mosquitto -g mosquitto -m 600 /mosquitto/auth/passwd /tmp/mosquitto-passwd
        install -o mosquitto -g mosquitto -m 600 /mosquitto/config/acl /tmp/mosquitto-acl
        sed -i 's/^allow_anonymous true$/allow_anonymous false/' "$conf"
        cat >>"$conf" <<'EOF'

# Zugriffsschutz (MQTT_AUTH=on)
password_file /tmp/mosquitto-passwd
acl_file /tmp/mosquitto-acl
EOF
        ;;
    off)
        echo "WARNUNG: MQTT_AUTH=off - Broker ohne Anmeldung und ACLs, jedes Gerät im Netz darf alles. Nur für Entwicklung." >&2
        ;;
    *)
        echo "MQTT_AUTH=$auth ist unbekannt (erlaubt: on, off)" >&2
        exit 1
        ;;
esac

echo "Mosquitto: Persistenz $persistence, Anmeldung $auth"
exec mosquitto -c "$conf"
