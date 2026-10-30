"""Logging der Pipeline-Dienste, siehe docs/adr/0004-logging.md.

Jeder Dienst ruft als Erstes ``setup_logging()`` auf. Danach wird jede Meldung eine
JSON-Zeile auf stdout (bzw. dem übergebenen Stream)::

    {"ts": "2026-10-02T08:00:00.123Z", "level": "INFO", "service": "migrate",
     "logger": "pipeline.migrate", "msg": "Migration angewendet",
     "ctx": {"file": "002_metadata.sql"}}

``msg`` ist ein fester Text. Werte stehen unter ``ctx``: aus ``extra=``, aus
``log_context()`` (pro Nachricht, Import, …) und aus ``bind_process_context()`` (für
den ganzen Prozess, z. B. ``ingest_run_id``)::

    with log_context(raw_id=123):
        log.info("SD-Import abgeschlossen", extra={"status": "complete"})
"""

import contextvars
import json
import logging
import sys
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime
from types import MappingProxyType, TracebackType
from typing import Any, TextIO

from pipeline.common.config.pipeline import (
    DB_OUTAGE_ERROR_AFTER_S,
    LOG_LEVEL,
    LOG_LEVEL_LIBS,
)
from pipeline.common.metrics import LOG_MESSAGES

log = logging.getLogger(__name__)

# Attribute, die jeder LogRecord hat; alles Übrige kam per extra=.
_RECORD_ATTRS = frozenset(logging.LogRecord("", 0, "", 0, "", (), None).__dict__) | {
    "message",
    "asctime",
}

_context: contextvars.ContextVar[Mapping[str, Any]] = contextvars.ContextVar(
    "log_context", default=MappingProxyType({})
)
_process_context: dict[str, Any] = {}


def bind_process_context(**fields: Any) -> None:
    """Felder für alle Meldungen des Prozesses setzen, in allen Threads."""
    _process_context.update(fields)


@contextmanager
def log_context(**fields: Any) -> Iterator[None]:
    """Felder für alle Meldungen innerhalb des Blocks setzen, z. B. ``raw_id``.

    Gilt nur im aktuellen Thread: Ein neuer Thread erbt den Kontext nicht.
    """
    token = _context.set({**_context.get(), **fields})
    try:
        yield
    finally:
        _context.reset(token)


def exception_type_name(exc: BaseException) -> str:
    """Voll qualifizierte Klasse, z. B. ``builtins.KeyError``.

    Dieselbe Schreibweise gilt für ``raw_processing.error_code`` (ADR 0004, A2).
    """
    cls = type(exc)
    return f"{cls.__module__}.{cls.__qualname__}"


def service_name() -> str | None:
    """Paketname des Dienstes bei ``python -m pipeline.<paket>``, sonst ``None``."""
    spec = getattr(sys.modules.get("__main__"), "__spec__", None)
    match spec.name.split(".") if spec is not None else []:
        case ["pipeline", package, *_]:
            return package
        case _:
            return None


class JsonFormatter(logging.Formatter):
    def __init__(self, service: str | None) -> None:
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.fromtimestamp(record.created, tz=UTC)
        line: dict[str, Any] = {
            "ts": ts.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
        }
        if self.service is not None:
            line["service"] = self.service
        line["logger"] = record.name
        line["msg"] = record.getMessage()

        extra = {k: v for k, v in record.__dict__.items() if k not in _RECORD_ATTRS}
        ctx = {**_process_context, **_context.get(), **extra}
        if ctx:
            line["ctx"] = ctx

        if record.exc_info and record.exc_info[1] is not None:
            line["exc_type"] = exception_type_name(record.exc_info[1])
            line["exc"] = self.formatException(record.exc_info)
        if record.stack_info:
            line["stack"] = self.formatStack(record.stack_info)

        # default=str: UUID, datetime, Path usw. als Text statt Abbruch.
        return json.dumps(line, ensure_ascii=False, default=str)


class MetricsHandler(logging.Handler):
    """Zählt jede Meldung je Level in ``pipeline_log_messages_total``."""

    def emit(self, record: logging.LogRecord) -> None:
        LOG_MESSAGES.labels(level=record.levelname).inc()


def setup_logging(stream: TextIO | None = None) -> None:
    """Logging des Prozesses einrichten (ADR 0004, E1).

    ``stream`` ist stdout; die CLI des SD-Importers nimmt stderr, weil ihre Ergebniszeilen
    auf stdout gehören (ADR 0012, A2).
    """
    handler = logging.StreamHandler(stream if stream is not None else sys.stdout)
    handler.setFormatter(JsonFormatter(service_name()))

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.addHandler(MetricsHandler())
    root.setLevel(LOG_LEVEL_LIBS)
    logging.getLogger("pipeline").setLevel(LOG_LEVEL)

    logging.captureWarnings(True)
    sys.excepthook = _log_uncaught
    threading.excepthook = _log_uncaught_in_thread


def _log_uncaught(
    exc_type: type[BaseException], exc: BaseException, tb: TracebackType | None
) -> None:
    if issubclass(exc_type, KeyboardInterrupt):
        sys.__excepthook__(exc_type, exc, tb)
        return
    log.critical("Unbehandelte Ausnahme", exc_info=exc)


def _log_uncaught_in_thread(args: threading.ExceptHookArgs) -> None:
    # Wie der Standard-Hook: SystemExit in einem Thread ist kein Fehler.
    if issubclass(args.exc_type, SystemExit):
        return
    log.critical(
        "Unbehandelte Ausnahme im Thread",
        exc_info=args.exc_value,
        extra={"thread_name": args.thread.name if args.thread else None},
    )


class Outage:
    """Ausfall einer Verbindung loggen (ADR 0004, D3).

    Den ersten Fehlschlag als WARNING; ist der Ausfall bei einem späteren Fehlschlag
    älter als ``error_after_s``, einmal ERROR; dazwischen nur DEBUG. Die Erholung nach
    einem Ausfall immer als INFO mit der Dauer.
    """

    def __init__(
        self,
        logger: logging.Logger,
        connection: str,
        error_after_s: float = DB_OUTAGE_ERROR_AFTER_S,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._log = logger
        self._connection = connection
        self._error_after_s = error_after_s
        self._clock = clock
        self._since: float | None = None
        self._error_logged = False

    @property
    def active(self) -> bool:
        """Läuft gerade ein Ausfall?"""
        return self._since is not None

    def failed(self, exc: BaseException) -> None:
        now = self._clock()
        fields = {
            "connection": self._connection,
            "error_type": exception_type_name(exc),
            "error": str(exc),
        }
        if self._since is None:
            self._since = now
            self._error_logged = False
            self._log.warning("Verbindung verloren", extra=fields)
        elif not self._error_logged and now - self._since >= self._error_after_s:
            self._error_logged = True
            self._log.error(
                "Verbindung dauerhaft verloren",
                extra={**fields, "outage_s": round(now - self._since, 1)},
            )
        else:
            self._log.debug("Verbindung weiterhin verloren", extra=fields)

    def recovered(self) -> None:
        if self._since is None:
            return
        self._log.info(
            "Verbindung wieder da",
            extra={
                "connection": self._connection,
                "outage_s": round(self._clock() - self._since, 1),
            },
        )
        self._since = None
