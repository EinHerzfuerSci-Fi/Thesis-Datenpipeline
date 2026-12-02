"""Eingabeprüfung von ``pipeline.evaluation.sessions`` (``Timeframe``, ``SessionQuery``);
die Abfragen selbst prüft ``tests/integration/test_evaluation_sessions.py``."""

from datetime import UTC, date, datetime, time, timedelta, timezone
from typing import Any, cast

import psycopg
import pytest
from pydantic import ValidationError

from pipeline.evaluation.sessions import (
    SessionQuery,
    Timeframe,
    load_sessions,
    session_titles,
)

DAY = date(2026, 11, 20)
# Die Prüfung liest Angaben ohne Zeitzone in der lokalen Zeit des Rechners; so gerechnet
# gelten die Erwartungen in jeder Zeitzone.
MIDNIGHT = datetime.combine(DAY, time.min).astimezone()
NEXT_MIDNIGHT = datetime.combine(DAY + timedelta(days=1), time.min).astimezone()

# Vor der Prüfung darf keine Abfrage laufen: Ohne Verbindung scheitert jeder DB-Zugriff.
NO_CONN = cast("psycopg.Connection", None)


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        ("c1_nir", ("c1_nir",)),
        (("c1_nir"), ("c1_nir",)),
        (("c1_nir", "teich_nir"), ("c1_nir", "teich_nir")),
        (["c1_nir", "teich_nir"], ("c1_nir", "teich_nir")),
    ],
)
def test_namen_werden_zum_tupel(given: Any, expected: tuple[str, ...]):
    query = SessionQuery(titles=given, devices=given)
    assert query.titles == expected
    assert query.devices == expected


def test_titel_aus_einem_generator():
    query = SessionQuery(titles=(t for t in ("c1_nir", "teich_nir")))
    assert query.titles == ("c1_nir", "teich_nir")


def test_ohne_filter_ist_alles_offen():
    query = SessionQuery(titles="c1_nir")
    assert (query.devices, query.start, query.end) == (None, None, None)
    assert Timeframe() == Timeframe(start=None, end=None)


@pytest.mark.parametrize("day", [DAY, "2026-11-20"])
def test_datum_als_start_ist_mitternacht_als_ende_der_folgetag(day: date | str):
    frame = Timeframe(start=day, end=day)
    assert frame.start == MIDNIGHT
    assert frame.end == NEXT_MIDNIGHT


@pytest.mark.parametrize(
    "moment",
    [datetime.combine(DAY, time(13, 50)), "2026-11-20T13:50", "2026-11-20 13:50:00"],
)
def test_zeitpunkt_ohne_zone_ist_lokal_und_bleibt_als_ende_stehen(moment: Any):
    local = datetime.combine(DAY, time(13, 50)).astimezone()
    frame = Timeframe(start=MIDNIGHT, end=moment)
    assert frame.end == local
    assert frame.end is not None
    assert frame.end.tzinfo is not None


def test_zeitpunkt_mit_zone_bleibt_derselbe_augenblick():
    plus_two = timezone(timedelta(hours=2))
    frame = Timeframe(
        start="2026-11-20T12:00:00+00:00",
        end=datetime(2026, 11, 20, 15, 0, tzinfo=plus_two),
    )
    assert frame.start == datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    assert frame.end == datetime(2026, 11, 20, 13, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    ("fields", "loc", "message"),
    [
        ({"titles": ()}, ("titles",), "at least 1 item"),
        ({"titles": ("c1_nir", "")}, ("titles", 1), "at least 1 character"),
        ({"titles": ("c1_nir", 5)}, ("titles", 1), "valid string"),
        ({"titles": None}, ("titles",), "valid tuple"),
        ({}, ("titles",), "Field required"),
        ({"titles": "a", "devices": ()}, ("devices",), "at least 1 item"),
        ({"titles": "a", "devices": ("",)}, ("devices", 0), "at least 1 character"),
        ({"titles": "a", "start": "20.11.2026"}, ("start",), "Invalid isoformat"),
        ({"titles": "a", "end": "morgen"}, ("end",), "Invalid isoformat"),
        # Zahlen läse pydantic sonst als Unix-Zeit
        ({"titles": "a", "start": 20261120}, ("start",), "valid datetime"),
        ({"titles": "a", "end": 3.5}, ("end",), "valid datetime"),
        ({"titles": "a", "start": "2026-11-21", "end": "2026-11-20"}, (), "leer"),
        ({"titles": "a", "start": MIDNIGHT, "end": MIDNIGHT}, (), "leer"),
        # Die Funktion heißt das Argument ``device``, das Modell ``devices``
        ({"titles": "a", "device": "Measure1"}, ("device",), "Extra inputs"),
    ],
)
def test_ungueltige_eingaben(fields: dict[str, Any], loc: tuple, message: str):
    with pytest.raises(ValidationError) as caught:
        SessionQuery(**fields)
    # Ein optionales Feld meldet zusätzlich, dass der Wert auch nicht None ist
    messages = [e["msg"] for e in caught.value.errors() if e["loc"] == loc]
    assert any(message in m for m in messages), caught.value.errors()


def test_ein_tag_als_start_und_ende_ist_nicht_leer():
    frame = Timeframe(start=DAY, end=DAY)
    assert frame.start is not None
    assert frame.end is not None
    assert frame.end - frame.start == timedelta(days=1)


def test_abfrage_ist_unveraenderlich():
    query = SessionQuery(titles="c1_nir")
    with pytest.raises(ValidationError, match="frozen"):
        query.titles = ()  # ty: ignore[invalid-assignment]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"titles": ()},
        {"titles": ("c1_nir",), "device": ()},
        {"titles": ("c1_nir",), "created": ("x", None)},
        {"titles": ("c1_nir",), "created": ("2026-11-21", "2026-11-20")},
    ],
)
def test_load_sessions_prueft_vor_der_abfrage(kwargs: dict[str, Any]):
    with pytest.raises(ValidationError):
        load_sessions(NO_CONN, **kwargs)


@pytest.mark.parametrize("created", [("x", None), ("2026-11-21", "2026-11-20"), (1, 2)])
def test_session_titles_prueft_vor_der_abfrage(created: Any):
    with pytest.raises(ValidationError):
        session_titles(NO_CONN, created)
