"""MQTT-Topics der Spec einordnen: Art der Nachricht, Absender, Gerät.

Grundlage sind die Vorlagen in ``datenspec.topics.TOPICS`` (z. B.
``thesis/{device_id}/alert/{alarm_id}``). Der Ingestor braucht daraus ``device_id`` und
das Metrik-Label ``kind``, der ``processor`` die Zuordnung Topic → Nachrichtentyp.
"""

import re
from dataclasses import dataclass
from functools import cache
from typing import Literal

from datenspec.topics import TOPICS, Topic

UNKNOWN = "unknown"

DEVICE_ID = re.compile(r"[0-9a-f]{16}")

_PLACEHOLDER = re.compile(r"\{(\w+)\}")


@dataclass(frozen=True, slots=True)
class TopicInfo:
    """Einordnung eines Topics.

    ``kind`` ist der Nachrichtentyp (``data``, ``cmd``, ``status`` …) bzw. ``unknown``.
    ``device_id`` ist das Geräte-Segment, sofern es gültig ist (16 Hex-Zeichen); bei
    ``cmd`` ist das der Ziel-Pico, nicht der Absender.
    """

    kind: str
    name: str | None = None
    sender: Literal["pico", "laptop"] | None = None
    device_id: str | None = None
    alarm_id: str | None = None

    @property
    def sender_device_id(self) -> str | None:
        """Gerät, das die Nachricht gesendet hat; ``None`` bei Laptop-Topics."""
        return self.device_id if self.sender == "pico" else None


_UNKNOWN = TopicInfo(kind=UNKNOWN)


def _pattern(template: str) -> re.Pattern[str]:
    parts = _PLACEHOLDER.split(template)
    regex = "".join(
        re.escape(part) if i % 2 == 0 else f"(?P<{part}>[^/]+)"
        for i, part in enumerate(parts)
    )
    return re.compile(regex)


@cache
def _patterns() -> tuple[tuple[re.Pattern[str], Topic], ...]:
    # Vorlagen ohne Platzhalter zuerst: thesis/all/cmd passt sonst auch auf
    # thesis/{device_id}/cmd (mit dem ungültigen Gerät "all").
    ordered = sorted(TOPICS, key=lambda t: "{" in t.template)
    return tuple((_pattern(t.template), t) for t in ordered)


def classify(topic: str) -> TopicInfo:
    """Topic einordnen; was keiner Vorlage entspricht, ist ``unknown``."""
    for pattern, spec in _patterns():
        match = pattern.fullmatch(topic)
        if match is None:
            continue
        fields = match.groupdict()
        device_id = fields.get("device_id")
        return TopicInfo(
            kind=spec.payload,
            name=spec.name,
            sender=spec.sender,
            device_id=device_id if device_id and DEVICE_ID.fullmatch(device_id) else None,
            alarm_id=fields.get("alarm_id"),
        )
    return _UNKNOWN
