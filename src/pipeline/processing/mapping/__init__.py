"""Abbildung einer geprüften Nachricht auf Zeilen, Metadaten und Ereignisse
(docs/plan-processor.md 5.2, 5.3).

``map_message`` liest über das ``Overlay`` und liefert ``Effects``; es verändert nichts.
Eine unerwartete Ausnahme wird zur Stand-Zeile ``error``/``mapping`` mit der
Ausnahmeklasse als Code und einem ERROR mit Stacktrace im Log (ADR 0004, A2).
"""

import logging

from datenspec.models import (
    AckRecord,
    AlertRecord,
    AnnotationMessage,
    CmdStart,
    CmdStop,
    DataRecord,
    ErrRecord,
    InfoRecord,
    LogRecord,
    RunEndRecord,
    RunStartRecord,
    SessionMessage,
    TagMessage,
    TeleRecord,
)

from pipeline.common.log import exception_type_name, log_context
from pipeline.processing.mapping.common import Tx
from pipeline.processing.mapping.laptop import (
    map_annotation,
    map_cmd,
    map_session,
    map_tag,
)
from pipeline.processing.mapping.meta import map_info, map_run
from pipeline.processing.mapping.records import map_data, map_event, map_status, map_tele
from pipeline.processing.parse import Parsed
from pipeline.processing.state import Effects, Overlay

log = logging.getLogger(__name__)


def map_message(parsed: Parsed, overlay: Overlay) -> Effects:
    try:
        return _dispatch(Tx(overlay, parsed))
    except Exception as exc:
        with log_context(raw_id=parsed.row.id):
            log.exception("Unerwartete Ausnahme bei der Abbildung einer Nachricht")
        return Effects(
            parsed.outcome().failed("mapping", exception_type_name(exc), str(exc))
        )


def _dispatch(tx: Tx) -> Effects:
    model = tx.parsed.model
    match model:
        case None:
            return map_status(tx)
        case DataRecord():
            return map_data(tx, model)
        case TeleRecord():
            return map_tele(tx, model)
        case AlertRecord() | ErrRecord() | LogRecord() | AckRecord():
            return map_event(tx, model)
        case InfoRecord():
            return map_info(tx, model)
        case RunStartRecord() | RunEndRecord():
            return map_run(tx, model)
        case CmdStart() | CmdStop():
            return map_cmd(tx, model)
        case SessionMessage():
            return map_session(tx, model)
        case AnnotationMessage():
            return map_annotation(tx, model)
        case TagMessage():
            return map_tag(tx, model)
    msg = f"keine Abbildung für {type(model).__name__}"
    raise TypeError(msg)
