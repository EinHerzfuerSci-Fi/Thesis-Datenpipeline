import importlib.machinery
import io
import json
import logging
import sys
import types
import uuid

import pytest

from pipeline.common import log as log_module
from pipeline.common.log import (
    JsonFormatter,
    Outage,
    bind_process_context,
    exception_type_name,
    log_context,
    service_name,
)


@pytest.fixture
def logged(monkeypatch: pytest.MonkeyPatch):
    """Logger mit JsonFormatter; liefert eine Funktion, die die Zeilen als dicts liest."""
    monkeypatch.setattr(log_module, "_process_context", {})
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter("test"))
    logger = logging.getLogger("pipeline.test_log")
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    logger.propagate = False

    def lines() -> list[dict]:
        return [json.loads(line) for line in stream.getvalue().splitlines()]

    yield logger, lines
    logger.removeHandler(handler)


def test_feste_felder(logged):
    logger, lines = logged
    logger.info("Dienst gestartet")

    [line] = lines()
    assert list(line) == ["ts", "level", "service", "logger", "msg"]
    assert line["ts"].endswith("Z")
    assert line["level"] == "INFO"
    assert line["service"] == "test"
    assert line["logger"] == "pipeline.test_log"
    assert line["msg"] == "Dienst gestartet"


def test_ctx_aus_prozess_kontext_und_extra(logged):
    logger, lines = logged
    run_id = uuid.uuid4()
    bind_process_context(ingest_run_id=run_id)
    with log_context(raw_id=1, device_id="e6614103e7a1b2c3"), log_context(raw_id=2):
        logger.info("SD-Import abgeschlossen", extra={"status": "complete"})
    logger.info("außerhalb")

    inside, outside = lines()
    assert inside["ctx"] == {
        "ingest_run_id": str(run_id),
        "raw_id": 2,
        "device_id": "e6614103e7a1b2c3",
        "status": "complete",
    }
    assert outside["ctx"] == {"ingest_run_id": str(run_id)}
    assert outside["msg"] == "außerhalb"


def test_extra_kollidiert_nicht_mit_festen_feldern(logged):
    logger, lines = logged
    logger.warning("Test", extra={"level": "hoch", "service": "x"})

    [line] = lines()
    assert line["level"] == "WARNING"
    assert line["service"] == "test"
    assert line["ctx"] == {"level": "hoch", "service": "x"}


def test_ausnahme(logged):
    logger, lines = logged
    try:
        {}["tcs"]
    except KeyError:
        logger.exception("Unerwartete Ausnahme bei der Verarbeitung")

    [line] = lines()
    assert line["exc_type"] == "builtins.KeyError"
    assert line["exc"].startswith("Traceback")
    assert "KeyError: 'tcs'" in line["exc"]


def test_exception_type_name_voll_qualifiziert():
    class MappingError(Exception):
        pass

    assert exception_type_name(ValueError()) == "builtins.ValueError"
    assert exception_type_name(MappingError()).endswith(
        "test_log.test_exception_type_name_voll_qualifiziert.<locals>.MappingError"
    )


@pytest.mark.parametrize(
    ("main_name", "expected"),
    [
        ("pipeline.migrate.__main__", "migrate"),
        ("pipeline.sd_import.__main__", "sd_import"),
        ("pytest.__main__", None),
        (None, None),
    ],
)
def test_service_name(monkeypatch: pytest.MonkeyPatch, main_name, expected):
    main = types.ModuleType("__main__")
    main.__spec__ = importlib.machinery.ModuleSpec(main_name, None) if main_name else None
    monkeypatch.setitem(sys.modules, "__main__", main)
    assert service_name() == expected


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_outage(logged):
    logger, lines = logged
    clock = FakeClock()
    outage = Outage(logger, "raw_db", error_after_s=180, clock=clock)

    outage.recovered()  # ohne Ausfall: nichts
    outage.failed(ConnectionError("weg"))
    clock.now = 60
    outage.failed(ConnectionError("weg"))
    clock.now = 180
    outage.failed(ConnectionError("weg"))
    clock.now = 240
    outage.failed(ConnectionError("weg"))
    clock.now = 300
    outage.recovered()

    assert [(line["level"], line["msg"]) for line in lines()] == [
        ("WARNING", "Verbindung verloren"),
        ("DEBUG", "Verbindung weiterhin verloren"),
        ("ERROR", "Verbindung dauerhaft verloren"),
        ("DEBUG", "Verbindung weiterhin verloren"),
        ("INFO", "Verbindung wieder da"),
    ]
    assert lines()[2]["ctx"]["outage_s"] == 180
    assert lines()[-1]["ctx"] == {"connection": "raw_db", "outage_s": 300}


def test_outage_kurzer_ausfall_ohne_error(logged):
    logger, lines = logged
    clock = FakeClock()
    outage = Outage(logger, "raw_db", error_after_s=180, clock=clock)

    outage.failed(ConnectionError("weg"))
    clock.now = 5
    outage.recovered()
    clock.now = 10
    outage.failed(ConnectionError("wieder weg"))

    assert [line["level"] for line in lines()] == ["WARNING", "INFO", "WARNING"]
