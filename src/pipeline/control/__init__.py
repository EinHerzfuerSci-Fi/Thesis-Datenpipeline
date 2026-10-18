"""Befehle und Sessions an die Picos senden (docs/adr/0011-befehls-bridge.md).

Gemeinsamer Code für die Befehls-Bridge (``pipeline.cmd_bridge``) und die spätere
Laptop-CLI:

- ``commands``: Nachrichten bauen (UUID, ``ts``) und gegen ``datenspec`` prüfen
- ``publisher``: per MQTT v5 senden, Befehle mit Message Expiry (``CMD_EXPIRY_S``)
"""
