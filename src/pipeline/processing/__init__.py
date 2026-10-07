"""Verarbeitung (``processor``): liest ``raw_messages``, schreibt Daten- und Metatabellen
und je Nachricht eine Stand-Zeile in ``raw_processing``.

Aufbau nach docs/adr/0003-ingest-elt.md und docs/plan-processor.md:

- ``rows``: Zeile aus ``raw_messages`` und Stand-Zeile (``Outcome``)
- ``parse``: Stufen ``json``, ``schema`` und die Prüfungen Topic ↔ Payload
- ``keys``: Schlüssel eines Datensatzes für die Duplikaterkennung
- ``timebase``: Gerätezeit aus ``ts``, ``up`` und dem Anker des Boots
"""
