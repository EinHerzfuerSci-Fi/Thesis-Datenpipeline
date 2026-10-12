"""Eine Zeile aus ``raw_messages`` und ihre Stand-Zeile für ``raw_processing``.

``Outcome`` enthält, was die Verarbeitung über eine Nachricht weiß (ADR 0003, B2, C);
``raw_id``, ``ts_received`` und ``source`` kommen beim Schreiben aus der ``RawRow``,
``processor_version`` und ``processed_at`` vom Dienst bzw. der DB.
"""

from dataclasses import dataclass, replace
from datetime import datetime
from typing import Literal

from pipeline.common.config.pipeline import PROCESSING_ERROR_MAX_LEN

type Source = Literal["mqtt", "sd"]
type Result = Literal["ok", "duplicate", "conflict", "error", "superseded", "ignored"]
type Stage = Literal["json", "schema", "mapping", "db"]


@dataclass(frozen=True, slots=True)
class RawRow:
    """Eine Nachricht aus ``raw_messages``."""

    id: int
    ts_received: datetime
    source: Source
    payload: str
    topic: str | None = None
    device_id: str | None = None
    import_id: int | None = None
    line_no: int | None = None
    mqtt_dup: bool | None = None
    mqtt_retained: bool | None = None
    decode_note: str | None = None


@dataclass(frozen=True, slots=True)
class Outcome:
    """Ergebnis der Verarbeitung einer Nachricht samt Schlüssel des Datensatzes."""

    result: Result
    error_stage: Stage | None = None
    error_code: str | None = None
    error: str | None = None
    kind: str | None = None
    schema_version: int | None = None
    device_id: str | None = None
    boot_id: int | None = None
    run_id: int | None = None
    seq: int | None = None
    record_uuid: str | None = None
    duplicate_of: int | None = None

    def failed(self, stage: Stage, code: str, error: str) -> Outcome:
        """Dieselben Schlüsselangaben, aber ``result = error``."""
        return replace(
            self,
            result="error",
            error_stage=stage,
            error_code=code,
            error=shorten(error),
            duplicate_of=None,
        )

    def with_result(self, result: Result, duplicate_of: int | None = None) -> Outcome:
        return replace(self, result=result, duplicate_of=duplicate_of)


def failure(
    stage: Stage,
    code: str,
    error: str,
    *,
    kind: str | None = None,
    schema_version: int | None = None,
    device_id: str | None = None,
    boot_id: int | None = None,
    run_id: int | None = None,
    seq: int | None = None,
    record_uuid: str | None = None,
) -> Outcome:
    """Stand-Zeile ``error`` mit den Schlüsselangaben, soweit lesbar."""
    known = Outcome(
        "ok",
        kind=kind,
        schema_version=schema_version,
        device_id=device_id,
        boot_id=boot_id,
        run_id=run_id,
        seq=seq,
        record_uuid=record_uuid,
    )
    return known.failed(stage, code, error)


def shorten(text: str) -> str:
    text = text.strip() or "-"
    if len(text) <= PROCESSING_ERROR_MAX_LEN:
        return text
    return text[: PROCESSING_ERROR_MAX_LEN - 1] + "…"
