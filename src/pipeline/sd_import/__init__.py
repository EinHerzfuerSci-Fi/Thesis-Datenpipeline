"""SD-Importer: JSONL-Dateien von der SD-Karte unverändert in die Rohdaten-DB
(docs/adr/0012-sd-importer.md, docs/plan-sd-import.md).

Bausteine:

- ``lines``: Zeilen einer Datei (Zeilennummer, Bytes, dekodierter Text)
- ``files``: welche Dateien der Inbox Kandidaten sind, und wann eine fertig kopiert ist
- ``archive``: Kopie ins Archiv, dabei gehasht, atomar und schreibgeschützt
- ``land``: eine Transaktion je Datei (``imports`` + ``raw_messages``)
- ``core``: ``import_file``, der gemeinsame Kern von Dienst, CLI und späterem Endpunkt
- ``inbox``, ``service``: der Dienst ``sd-importer`` (watchdog + Polling)
- ``cli``: ``python -m pipeline.sd_import import <pfad>…``
"""
