"""Befehle und Sessions bauen (``pipeline.control.commands``, ADR 0011)."""

import json

import pytest
from datenspec.models.laptop import parse_laptop_message

from pipeline.control.commands import (
    InvalidCommand,
    cmd_topic,
    encode,
    new_session,
    new_start,
    new_stop,
)

PICO = "e6614103e7a1b2c3"


def test_start_entspricht_der_spec():
    cmd = new_start(duration=600, profile="turbidity", session=None, now=lambda: 1.5)
    wire = json.loads(encode(cmd))
    assert wire == {
        "v": 2,
        "k": "cmd",
        "id": cmd.id,
        "act": "start",
        "dur": 600,
        "session": None,
        "profile": "turbidity",
        "run": None,
        "ts": 1.5,
    }
    assert parse_laptop_message(encode(cmd), forbid_extra=True) == cmd


def test_stop_entspricht_der_spec():
    cmd = new_stop(7)
    assert parse_laptop_message(encode(cmd), forbid_extra=True) == cmd
    assert (cmd.action, cmd.run, cmd.duration) == ("stop", 7, None)


def test_jede_nachricht_bekommt_eine_eigene_id():
    ids = {new_start(duration=None, profile=None, session=None).id for _ in range(20)}
    assert len(ids) == 20


def test_session_entspricht_der_spec():
    session = new_session("Kalibrierung Becken 2", "calibration")
    assert parse_laptop_message(encode(session), forbid_extra=True) == session
    start = new_start(duration=None, profile=None, session=session.id)
    assert start.session == session.id


@pytest.mark.parametrize(
    ("build", "fehler"),
    [
        (lambda: new_start(duration=0, profile=None, session=None), "dur"),
        (lambda: new_start(duration=None, profile="Turbidity", session=None), "profile"),
        (lambda: new_start(duration=None, profile=None, session="keine-uuid"), "session"),
        (lambda: new_stop(-1), "run"),
        (lambda: new_session("  ", "normal"), "Titel"),
        (lambda: new_session("Test", "sonstiges"), "variety"),
    ],
)
def test_ungueltig(build, fehler):
    with pytest.raises(InvalidCommand, match=fehler):
        build()


def test_topics():
    assert cmd_topic(PICO) == f"thesis/{PICO}/cmd"
    assert cmd_topic("all") == "thesis/all/cmd"
    for target in ("E6614103E7A1B2C3", "+", "#", "laptop", f"{PICO}/x", ""):
        with pytest.raises(InvalidCommand):
            cmd_topic(target)
