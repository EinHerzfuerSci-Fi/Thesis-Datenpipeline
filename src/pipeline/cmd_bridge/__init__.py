"""Befehls-Bridge: HTTP → MQTT für Befehle aus Grafana (docs/adr/0011-befehls-bridge.md).

``POST /commands`` mit Bearer-Token fächert einen Start oder Stopp auf einzelne Picos auf
(eine ``cmd_id`` je Gerät, nie ``thesis/all/cmd``) und legt auf Wunsch vorher eine neue
Session an. Aufruf: ``python -m pipeline.cmd_bridge`` (Dienst ``cmd-bridge``).
"""
