"""Abgleich MQTT ↔ SD je Boot (docs/adr/0013-abgleich-mqtt-sd.md, docs/plan-abgleich.md).

- ``compare``: MQTT- und SD-Kopie nebeneinander, abweichende Werte (aus dem Notebook)
- ``card``: Einstufung je Datensatz über ``uptime_ms`` und ``sd_state`` (C3)
- ``boot``: alles für einen Boot: Zusammenfassung und Detailzeilen
- ``pending``, ``load``, ``store``: Rohdaten-DB lesen, Ergebnisse schreiben
- ``cycle``: ein Durchlauf über alle offenen Boots
"""

# Version der Logik: bei jeder Änderung, die Ergebnisse ändert, erhöhen. Eine neue Version
# gleicht alle Boots neu ab (C4); der Stand des Codes steht getrennt in pipeline_version.
ANALYSIS_VERSION = "1"

# Label ``analysis`` der Metriken (ADR 0005 B5, angepasst durch ADR 0013).
ANALYSIS = "source_comparison"
