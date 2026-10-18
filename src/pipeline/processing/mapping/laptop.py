"""Nachrichten vom Laptop: ``cmd``, ``session``, ``annotation``, ``tag``
(docs/plan-processor.md 5.3). Zeitangaben sind Unix-Sekunden des Laptops."""

from dataclasses import replace

from datenspec.models import (
    AnnotationMessage,
    CmdStart,
    CmdStop,
    SessionMessage,
    TagMessage,
)

from pipeline.processing.keys import UuidKey
from pipeline.processing.mapping.common import Tx
from pipeline.processing.state import Effects, SessionState
from pipeline.processing.timebase import unix_seconds


def map_cmd(tx: Tx, message: CmdStart | CmdStop) -> Effects:
    session = message.session if isinstance(message, CmdStart) else None
    tx.ensure_session(session)
    tx.add_row(
        "commands",
        {
            "cmd_id": message.id,
            "target_device_id": tx.parsed.target_device_id,
            "action": message.action,
            "dur_s": message.duration,
            "session_id": session,
            "profile": message.profile,
            "run_id": message.run,
            "ts_sent": unix_seconds(message.timestamp),
            "ts_received": tx.row.ts_received,
        },
    )
    return tx.done()


def map_session(tx: Tx, message: SessionMessage) -> Effects:
    session = tx.session(message.id)
    if session is not None and not session.is_placeholder:
        # Gleiche id schon gefüllt; die Duplikaterkennung fängt das sonst vorher ab.
        return tx.only("conflict", first_of=UuidKey("session", message.id))
    fields = {
        "title": message.title,
        "variety": message.variety,
        "created_at": unix_seconds(message.timestamp),
    }
    base = session or SessionState(message.id, tx.row.ts_received)
    tx.put_session(
        replace(base, is_placeholder=False, fields=fields, ts_received=tx.row.ts_received)
    )
    return tx.done()


def map_annotation(tx: Tx, message: AnnotationMessage) -> Effects:
    if message.device_id is not None:
        tx.ensure_device(message.device_id)  # P11: Notiz zu unbekanntem Pico legt ihn an
    tx.ensure_session(message.session)
    tx.add_row(
        "annotations",
        {
            "annotation_id": message.id,
            "ts": unix_seconds(message.timestamp),
            "note": message.text,
            "device_id": message.device_id,
            "run_id": message.run,
            "session_id": message.session,
            "ts_received": tx.row.ts_received,
        },
    )
    return tx.done()


def map_tag(tx: Tx, message: TagMessage) -> Effects:
    tx.add_row(
        "run_tags",
        {
            "tag_id": message.id,
            "device_id": message.device_id,
            "run_id": message.run,
            "key": message.key,
            "value": message.value,
            "ts": unix_seconds(message.timestamp),
            "ts_received": tx.row.ts_received,
        },
    )
    return tx.done()
