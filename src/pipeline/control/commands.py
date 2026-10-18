"""Befehle (``cmd``) und Sessions bauen und gegen die Spec prüfen (ADR 0011, C und H).

Jede Nachricht bekommt eine neue UUID und ``ts`` = Sendezeit (Unix-Sekunden UTC). Das
Ziel eines Befehls steht im Topic, nicht in der Nachricht (architecture.md §4.4).
"""

import time
import uuid
from collections.abc import Callable
from typing import Any

from datenspec.models import SCHEMA_VERSION
from datenspec.models.laptop import CmdStart, CmdStop, SessionMessage
from pydantic import BaseModel, ValidationError

from pipeline.common.topics import DEVICE_ID

ALL_TARGET = "all"
SESSION_TOPIC = "thesis/laptop/session"


class InvalidCommand(ValueError):
    """Nachricht entspricht nicht der Spec; nichts gesendet."""


def cmd_topic(target: str) -> str:
    """``thesis/<device_id>/cmd`` bzw. ``thesis/all/cmd``; anderes ist ungültig."""
    if target != ALL_TARGET and not DEVICE_ID.fullmatch(target):
        msg = f"Ungültige device_id: {target!r} (16 Hex-Zeichen, klein)"
        raise InvalidCommand(msg)
    return f"thesis/{target}/cmd"


def new_start(
    *,
    duration: int | None,
    profile: str | None,
    session: str | None,
    now: Callable[[], float] = time.time,
) -> CmdStart:
    return _validate(
        CmdStart,
        {
            "v": SCHEMA_VERSION,
            "k": "cmd",
            "id": str(uuid.uuid4()),
            "act": "start",
            "dur": duration,
            "session": session,
            "profile": profile,
            "run": None,
            "ts": now(),
        },
    )


def new_stop(run: int, *, now: Callable[[], float] = time.time) -> CmdStop:
    return _validate(
        CmdStop,
        {
            "v": SCHEMA_VERSION,
            "k": "cmd",
            "id": str(uuid.uuid4()),
            "act": "stop",
            "dur": None,
            "session": None,
            "profile": None,
            "run": run,
            "ts": now(),
        },
    )


def new_session(
    title: str, variety: str, *, now: Callable[[], float] = time.time
) -> SessionMessage:
    # Die Spec erlaubt einen leeren Titel; eine Session ohne Titel ist in Grafana aber
    # nicht wiederzufinden (ADR 0011, H).
    if not title.strip():
        msg = "Titel der Session ist leer"
        raise InvalidCommand(msg)
    return _validate(
        SessionMessage,
        {
            "v": SCHEMA_VERSION,
            "k": "session",
            "id": str(uuid.uuid4()),
            "title": title,
            "variety": variety,
            "ts": now(),
        },
    )


def encode(message: BaseModel) -> bytes:
    """JSON mit den Kurznamen der Spec (``v``, ``k``, ``act`` …)."""
    return message.model_dump_json(by_alias=True).encode()


def _validate[M: BaseModel](model: type[M], data: dict[str, Any]) -> M:
    try:
        return model.model_validate(data)
    except ValidationError as exc:
        problems = "; ".join(
            f"{'.'.join(str(p) for p in err['loc']) or model.__name__}: {err['msg']}"
            for err in exc.errors(include_input=False)
        )
        raise InvalidCommand(problems) from None
