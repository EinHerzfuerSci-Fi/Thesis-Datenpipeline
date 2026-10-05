"""MQTT-Ingestor: speichert jede Nachricht unter ``thesis/#`` unverändert in
``raw_messages`` und bestätigt sie erst nach dem Commit.

Aufbau nach docs/adr/0006-mqtt-ingest.md und docs/plan-mqtt-ingest.md:

- ``receiver``: paho-Client (MQTT v5, ``manual_ack``); die Callbacks legen nur
  ``Received`` bzw. ``IngestEvent`` in eine Queue
- ``writer``: Writer-Thread, Micro-Batches per ``COPY``, PUBACK nach dem Commit
- ``service``: Start, Threads, geordnetes Beenden
"""
