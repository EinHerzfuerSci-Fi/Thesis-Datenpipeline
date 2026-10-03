"""Einstellungen der Pipeline als Konstanten, siehe docs/adr/0004-logging.md (E2).

Eine Änderung erfordert einen neuen Build des Images. Netzwerk (Hosts, Ports) und
DB-Zugangsdaten stehen nicht hier, sie kommen aus Umgebungsvariablen.
"""

# Level der eigenen Logger (pipeline.*).
LOG_LEVEL = "INFO"

# Level aller übrigen Logger (psycopg, paho-mqtt, watchdog, …).
LOG_LEVEL_LIBS = "WARNING"

# Dauert ein Ausfall der DB-Verbindung so lange, wird er einmal als ERROR geloggt (D3).
DB_OUTAGE_ERROR_AFTER_S = 180
