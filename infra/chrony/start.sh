#!/bin/sh
# Startet chrony als NTP-Server für die Picos (docs/adr/0010-zeitserver.md).
#
# chronyd läuft mit -x: Es stellt die Uhr der Docker-VM nicht, misst aber ihre Abweichung
# zu den Quellen und liefert die korrigierte Zeit aus. Ohne erreichbare Quelle antwortet
# es mit der eigenen Uhr als Stratum 10 (local in chrony.conf).
#
# NTP_UPSTREAM
#   Quellen, durch Leerzeichen getrennt (Hostnamen, Pools oder IP-Adressen); Standard
#   "ptbtime1.ptb.de ptbtime2.ptb.de ptbtime3.ptb.de" (PTB, gesetzliche Zeit)
#   off   ohne Internet, nur die Uhr des Hosts (Stratum 10)
set -euf

base=/etc/chrony/chrony.conf
conf=/tmp/chrony.conf
upstream="${NTP_UPSTREAM:-ptbtime1.ptb.de ptbtime2.ptb.de ptbtime3.ptb.de}"

cp "$base" "$conf"

if [ "$upstream" = off ]; then
    echo "chrony: ohne Internet-Abgleich (NTP_UPSTREAM=off), Stratum 10 aus der Uhr des Hosts"
else
    printf '\n# Quellen (NTP_UPSTREAM)\n' >>"$conf"
    for host in $upstream; do
        case "$host" in
            -* | *[!A-Za-z0-9.:-]*)
                echo "NTP_UPSTREAM: ungültiger Eintrag '$host' (erlaubt: Hostnamen oder IP-Adressen, durch Leerzeichen getrennt, oder off)" >&2
                exit 1
                ;;
        esac
        # pool löst einen Namen in alle Adressen auf; für einzelne Server gleichwertig.
        echo "pool $host iburst" >>"$conf"
    done
    echo "chrony: Abgleich mit $upstream, ohne Erreichbarkeit Stratum 10"
fi

# Nach einem harten Stopp (VM-Neustart, Ruhezustand) bleibt die PID-Datei in der
# Schreibschicht des Containers liegen und enthält "1". chronyd läuft hier selbst als
# PID 1, hält sich daher für eine zweite Instanz und beendet sich bei jedem Neustart.
# In diesem Container läuft chronyd nur über dieses Skript, die Datei ist also immer alt.
rm -f /run/chrony/chronyd.pid

exec chronyd -d -x -f "$conf"
