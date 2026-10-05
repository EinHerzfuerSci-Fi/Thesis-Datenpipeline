"""Was der paho-Netzwerkthread in die Queue legt: Nachrichten und Verbindungsereignisse."""

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

EventName = Literal["start", "stop", "connected", "disconnected"]


@dataclass(frozen=True, slots=True)
class Received:
    """Eine empfangene Nachricht, so wie sie im ``on_message``-Callback ankam.

    ``connection`` ist die Nummer der Verbindung, auf der sie kam: Bestätigt wird nur,
    was auf der aktuellen Verbindung empfangen wurde (ADR 0006, I3). ``received_at`` ist
    ``time.monotonic()`` beim Empfang (für das Alter unbestätigter Nachrichten).
    """

    topic: str
    payload: bytes
    ts_received: datetime
    dup: bool
    retained: bool
    mid: int
    qos: int
    connection: int
    received_at: float
    topic_note: str | None = None


@dataclass(frozen=True, slots=True)
class IngestEvent:
    """Eine Zeile für ``ingest_events``; ``ts`` ist der Zeitpunkt des Ereignisses."""

    event: EventName
    ts: datetime
    reason: str | None = None
    session_present: bool | None = None


type QueueItem = Received | IngestEvent
