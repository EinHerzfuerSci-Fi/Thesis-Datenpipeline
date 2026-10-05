"""MQTT-Topics wie in ``datenspec.topics`` (Spec v0.3.0, ``architecture.md`` §4.1).

Kopie der Templates, die der Simulator braucht. Ein Test vergleicht sie mit
``datenspec.topics.TOPICS``, sobald das Paket installiert ist.
"""

QOS = 1

TEMPLATES: dict[str, str] = {
    "data": "thesis/{device_id}/data",
    "tele": "thesis/{device_id}/tele",
    "alert": "thesis/{device_id}/alert/{alarm_id}",
    "err": "thesis/{device_id}/err",
    "log": "thesis/{device_id}/log",
    "info": "thesis/{device_id}/info",
    "run": "thesis/{device_id}/run",
    "status": "thesis/{device_id}/status",
    "cmd": "thesis/{device_id}/cmd",
    "cmd_all": "thesis/all/cmd",
    "ack": "thesis/{device_id}/cmd/ack",
    "session": "thesis/laptop/session",
    "annotation": "thesis/laptop/annotation",
    "tag": "thesis/laptop/tag",
}

RETAINED = frozenset({"alert", "info", "status"})

STATUS_ONLINE = b"online"
STATUS_OFFLINE = b"offline"


def topic(name: str, device_id: str | None = None, alarm_id: str | None = None) -> str:
    """Topic für ``name``; ``device_id`` bzw. ``alarm_id`` nur, wo das Template sie hat."""
    return TEMPLATES[name].format(device_id=device_id, alarm_id=alarm_id)


def kind_of(topic_name: str) -> str | None:
    """Name des Topics (Schlüssel in ``TEMPLATES``) zu einem konkreten Topic, sonst ``None``."""
    parts = topic_name.split("/")
    matches: list[tuple[int, str]] = []
    for name, template in TEMPLATES.items():
        tparts = template.split("/")
        if len(tparts) == len(parts) and all(
            t.startswith("{") or t == p for t, p in zip(tparts, parts, strict=True)
        ):
            matches.append((template.count("{"), name))
    # Das genaueste Template gewinnt: thesis/all/cmd ist cmd_all, nicht cmd von "all".
    return min(matches)[1] if matches else None
