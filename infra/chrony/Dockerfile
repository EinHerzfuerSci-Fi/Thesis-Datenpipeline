# Zeitserver für die Picos (docs/adr/0010-zeitserver.md): nur chrony auf Alpine.
# Konfiguration und Startskript bindet compose.yaml aus infra/chrony/ ein, wie bei
# Mosquitto; nach einer Änderung an dieser Datei: docker compose build chrony
FROM alpine:3.22.6

RUN apk add --no-cache "chrony~4.6"

EXPOSE 123/udp
