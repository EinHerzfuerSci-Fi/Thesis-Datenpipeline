"""Stufen ``json`` und ``schema`` sowie die Prüfungen Topic ↔ Payload
(docs/plan-processor.md, 5.1).

``parse(row)`` liefert entweder ein ``Parsed`` (gültig, bereit für die Abbildung) oder
direkt die Stand-Zeile (``Outcome``): ``ignored`` für unbekannte Topics, ``error`` mit
Stufe und Code für alles, was hier scheitert. Validiert wird mit den Modellen aus
``datenspec`` (ADR 0006, I7); bei einem Fehler werden die Schlüsselangaben, soweit
lesbar, aus dem rohen JSON übernommen, damit auch Fehlerzeilen zu ihrem Datensatz
führen.
"""

import json
import logging
import re
from dataclasses import dataclass
from typing import Any

from datenspec.models import (
    LAPTOP_KINDS,
    LaptopMessage,
    Record,
    RecordHeader,
    laptop_adapter,
    record_adapter,
)
from pydantic import TypeAdapter, ValidationError

from pipeline.common.log import exception_type_name, log_context
from pipeline.common.raw_store import FALLBACK_PREFIX
from pipeline.common.topics import UNKNOWN, TopicInfo, classify
from pipeline.processing.keys import BootKey, DataKey, RecordKey, UuidKey
from pipeline.processing.rows import Outcome, RawRow, Stage, failure

log = logging.getLogger(__name__)

STATUS_VALUES = frozenset({"online", "offline"})

_HEX16 = re.compile(r"[0-9a-f]{16}")
_UUID = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
_INT32_MAX = 2**31 - 1
_KIND_MAX_LEN = 32


@dataclass(frozen=True, slots=True)
class Parsed:
    """Gültige Nachricht: Art, Modell und, bei ``cmd``, das Ziel aus dem Topic."""

    row: RawRow
    kind: str
    model: Record | LaptopMessage | None
    """``None`` nur bei ``status`` (Klartext ohne Schema)."""
    status: str | None = None
    target_device_id: str | None = None
    """Ziel eines ``cmd`` aus dem Topic; ``None`` bei ``thesis/all/cmd``."""

    @property
    def record(self) -> RecordHeader | None:
        """Das Modell, wenn die Nachricht ein Pico-Datensatz ist."""
        return self.model if isinstance(self.model, RecordHeader) else None

    @property
    def device_id(self) -> str | None:
        """``device_id`` der Stand-Zeile (plan-processor.md 5.6)."""
        if self.record is not None:
            return self.record.device_id
        if self.kind == "status":
            return self.row.device_id
        if self.kind == "cmd":
            return self.target_device_id
        return getattr(self.model, "device_id", None)

    @property
    def key(self) -> RecordKey | None:
        """Schlüssel für die Duplikaterkennung; ``None`` bei ``status``."""
        record = self.record
        if record is not None:
            if self.kind == "data" and record.run is not None:  # in data Pflicht
                return DataKey(record.device_id, record.run, record.seq, self.row.source)
            return BootKey(
                record.device_id, record.boot, self.kind, record.seq, self.row.source
            )
        record_uuid = getattr(self.model, "id", None)
        return UuidKey(self.kind, record_uuid) if record_uuid is not None else None

    def outcome(self) -> Outcome:
        """Stand-Zeile ``ok`` mit allen Schlüsselangaben."""
        record = self.record
        return Outcome(
            "ok",
            kind=self.kind,
            schema_version=getattr(self.model, "schema_version", None),
            device_id=self.device_id,
            boot_id=record.boot if record else None,
            run_id=record.run if record else getattr(self.model, "run", None),
            seq=record.seq if record else None,
            record_uuid=None if record else getattr(self.model, "id", None),
        )


def parse(row: RawRow) -> Parsed | Outcome:
    """Nachricht lesen und prüfen; eine unerwartete Ausnahme wird zur Stand-Zeile
    ``error`` mit der Ausnahmeklasse als Code (ADR 0004, A2)."""
    stage: Stage = "json"
    try:
        if row.decode_note is not None and row.decode_note.startswith(FALLBACK_PREFIX):
            return failure("mapping", "ingest_fallback", row.decode_note)
        info = classify(row.topic) if row.source == "mqtt" and row.topic else None
        if row.source == "mqtt" and (info is None or info.kind == UNKNOWN):
            return Outcome("ignored")
        if info is not None and info.kind == "status":
            stage = "schema"
            return _status(row, info)
        adapter: TypeAdapter[Any] = (
            laptop_adapter
            if info is not None and info.sender == "laptop"
            else record_adapter
        )
        stage = "schema"  # json und schema prüft validate_json in einem Aufruf
        try:
            model = adapter.validate_json(row.payload)
        except ValidationError as exc:
            return _invalid(row, exc)
        stage = "mapping"
        return _check_topic(row, info, model)
    except Exception as exc:
        with log_context(raw_id=row.id):
            log.exception("Unerwartete Ausnahme beim Lesen einer Nachricht")
        return failure(stage, exception_type_name(exc), str(exc), **_peek(row.payload))


def _status(row: RawRow, info: TopicInfo) -> Parsed | Outcome:
    if info.device_id is None:
        return failure("mapping", "topic_dev", "Gerät im Topic ungültig", kind="status")
    if row.payload not in STATUS_VALUES:
        return failure(
            "schema",
            "status_value",
            f"status {row.payload[:40]!r} statt online/offline",
            kind="status",
            device_id=info.device_id,
        )
    return Parsed(row, "status", None, status=row.payload)


def _invalid(row: RawRow, exc: ValidationError) -> Outcome:
    errors = exc.errors(include_url=False)
    first = errors[0]
    key = _peek(row.payload)
    if first["type"] == "json_invalid":
        return failure("json", "json_invalid", first["msg"], **key)
    if row.source == "sd" and key.get("kind") in LAPTOP_KINDS:
        return failure(
            "mapping",
            "laptop_kind_on_sd",
            f"Laptop-Nachricht ({key['kind']}) in einer SD-Datei",
            **key,
        )
    location = ".".join(str(part) for part in first["loc"]) or "(Nachricht)"
    more = f" (+{len(errors) - 1} weitere)" if len(errors) > 1 else ""
    return failure("schema", first["type"], f"{location}: {first['msg']}{more}", **key)


def _check_topic(
    row: RawRow, info: TopicInfo | None, model: Record | LaptopMessage
) -> Parsed | Outcome:
    kind = model.kind
    target = None
    if info is not None and info.kind == "cmd" and info.name != "cmd_all":
        target = info.device_id
    parsed = Parsed(row, kind, model, target_device_id=target)
    if info is None:  # SD: kein Topic
        return parsed
    mismatch = _topic_mismatch(info, parsed)
    if mismatch is None:
        return parsed
    code, message = mismatch
    return parsed.outcome().failed("mapping", code, message)


def _topic_mismatch(info: TopicInfo, parsed: Parsed) -> tuple[str, str] | None:
    if parsed.kind != info.kind:
        return "topic_kind", f"k = {parsed.kind!r} auf einem Topic für {info.kind!r}"
    record = parsed.record
    if record is not None and record.device_id != info.device_id:
        return "topic_dev", f"dev = {record.device_id} im Payload, Topic {info.device_id}"
    if parsed.kind == "alert" and getattr(parsed.model, "id", None) != info.alarm_id:
        alarm = getattr(parsed.model, "id", None)
        return "topic_alarm_id", f"id = {alarm!r} im Payload, Topic {info.alarm_id!r}"
    if parsed.kind == "cmd" and info.name != "cmd_all" and info.device_id is None:
        return "topic_target", "Ziel im Topic ist keine gültige device_id"
    return None


def _peek(payload: str) -> dict[str, Any]:
    """Schlüsselangaben aus rohem JSON, soweit gültig; für Stand-Zeilen mit ``error``."""
    try:
        data = json.loads(payload)
    except ValueError:
        return {}
    if not isinstance(data, dict):
        return {}
    key: dict[str, Any] = {}
    kind = data.get("k")
    if isinstance(kind, str) and 0 < len(kind) <= _KIND_MAX_LEN:
        key["kind"] = kind
    version = data.get("v")
    if _is_int(version, 1, 32767):
        key["schema_version"] = version
    dev = data.get("dev")
    if isinstance(dev, str) and _HEX16.fullmatch(dev):
        key["device_id"] = dev
    for field, column in (("boot", "boot_id"), ("run", "run_id"), ("seq", "seq")):
        if _is_int(value := data.get(field), 0, _INT32_MAX):
            key[column] = value
    record_uuid = data.get("id")
    if (
        kind in LAPTOP_KINDS
        and isinstance(record_uuid, str)
        and _UUID.fullmatch(record_uuid)
    ):
        key["record_uuid"] = record_uuid
    return key


def _is_int(value: object, low: int, high: int) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and low <= value <= high
