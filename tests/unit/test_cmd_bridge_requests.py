"""Befehls-Bridge ohne Broker und DB: Prüfung, Auffächerung, Stopp, Status-Codes
(docs/adr/0011-befehls-bridge.md, C, C-1, C-2, H)."""

import json
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from typing import Any

import pytest
from datenspec.models.laptop import CmdStart
from fastapi.testclient import TestClient
from pydantic import BaseModel

from pipeline.cmd_bridge.app import create_app
from pipeline.cmd_bridge.runs import RunLookupError
from pipeline.cmd_bridge.service import CommandBridge
from pipeline.control.commands import SESSION_TOPIC, cmd_topic, encode
from pipeline.control.publisher import PublishResult

TOKEN = "test-token-0123456789"  # noqa: S105 (Test-Token)
AUTH = {"Authorization": f"Bearer {TOKEN}"}
A, B, C = "0123456789abcdef", "fedcba9876543210", "e6614103e7a1b2c3"


@dataclass
class FakePublisher:
    connected: bool = True
    # Topic → Ergebnis; fehlt das Topic, ist der Publish erfolgreich.
    failures: dict[str, str] = field(default_factory=dict)
    sent: list[tuple[str, dict[str, Any]]] = field(default_factory=list)

    def _publish(self, topic: str, message: BaseModel) -> PublishResult:
        if topic in self.failures:
            return PublishResult(ok=False, reason=self.failures[topic])
        self.sent.append((topic, json.loads(encode(message))))
        return PublishResult(ok=True, reason="Success")

    def send_cmd(self, target: str, message: BaseModel) -> PublishResult:
        return self._publish(cmd_topic(target), message)

    def send_session(self, message: BaseModel) -> PublishResult:
        return self._publish(SESSION_TOPIC, message)


@dataclass
class FakeRuns:
    runs: dict[str, int] = field(default_factory=dict)
    down: bool = False
    asked: list[list[str]] = field(default_factory=list)

    def active_runs(self, devices: Sequence[str]) -> dict[str, int]:
        self.asked.append(list(devices))
        if self.down:
            msg = "connection refused"
            raise RunLookupError(msg)
        return {d: r for d, r in self.runs.items() if d in devices}


@pytest.fixture
def publisher() -> FakePublisher:
    return FakePublisher()


@pytest.fixture
def runs() -> FakeRuns:
    return FakeRuns()


@pytest.fixture
def client(publisher: FakePublisher, runs: FakeRuns) -> Iterator[TestClient]:
    with TestClient(create_app(CommandBridge(TOKEN, publisher, runs))) as test_client:
        yield test_client


def post(client: TestClient, body: Any, headers: dict[str, str] | None = AUTH):
    content = body if isinstance(body, (bytes, str)) else json.dumps(body)
    return client.post("/commands", content=content, headers=headers or {})


# Token (E) -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "headers",
    [
        None,
        {"Authorization": TOKEN},
        {"Authorization": f"Bearer {TOKEN}x"},
        {"Authorization": "Bearer falsch"},
        {"Authorization": f"bearer {TOKEN}"},
    ],
)
def test_ohne_gueltiges_token_401(client, publisher, headers):
    response = post(client, {"devices": [A], "act": "start"}, headers)
    assert response.status_code == 401
    assert publisher.sent == []


def test_token_vor_der_pruefung_des_bodys(client):
    assert post(client, b"{kaputt", None).status_code == 401


# Prüfung (C) ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "body",
    [
        b"{kaputt",
        b"",
        [A],
        {"act": "start"},
        {"devices": [], "act": "start"},
        {"devices": ["all"], "act": "start"},
        {"devices": [A, "all"], "act": "start"},
        {"devices": ["0123456789ABCDEF"], "act": "start"},
        {"devices": [f"{A}/x"], "act": "start"},
        {"devices": [A], "act": "reboot"},
        {"devices": [A], "act": "start", "dur": 0},
        {"devices": [A], "act": "start", "dur": "600"},
        {"devices": [A], "act": "start", "dur": 1.5},
        {"devices": [A], "act": "start", "profile": "Turbidity"},
        {"devices": [A], "act": "start", "profile": ""},
        {"devices": [A], "act": "start", "session": None},
        {"devices": [A, A], "act": "start"},
        {
            "devices": [A],
            "act": "start",
            "new_session": {"title": "", "variety": "normal"},
        },
        {"devices": [A], "act": "start", "new_session": {"title": "x", "variety": "neu"}},
        {"devices": [A], "act": "start", "new_session": {"title": "x"}},
        {"devices": [A], "act": "stop", "dur": 600},
        {"devices": [A], "act": "stop", "profile": "turbidity"},
        {
            "devices": [A],
            "act": "stop",
            "new_session": {"title": "x", "variety": "normal"},
        },
    ],
    ids=lambda b: repr(b)[:60],
)
def test_ungueltig_400_nichts_gesendet(client, publisher, runs, body):
    runs.runs = {A: 3}
    response = post(client, body)
    assert response.status_code == 400
    assert response.json()["error"] == "Ungültige Anfrage"
    assert publisher.sent == []
    assert runs.asked == []


def test_fehler_ohne_eingaben_im_text(client):
    response = post(client, {"devices": ["geheim-xyz"], "act": "start"})
    assert response.status_code == 400
    assert "geheim-xyz" not in response.text


# Auffächerung (B) ----------------------------------------------------------------------


def test_start_je_geraet_ein_befehl(client, publisher):
    response = post(
        client, {"devices": [A, B, C], "act": "start", "dur": 600, "profile": None}
    )
    assert response.status_code == 200
    body = response.json()
    assert body["session_id"] is None
    assert [t for t, _ in publisher.sent] == [cmd_topic(d) for d in (A, B, C)]
    ids = [msg["id"] for _, msg in publisher.sent]
    assert len(set(ids)) == 3
    for _, msg in publisher.sent:
        cmd = CmdStart.model_validate_json(json.dumps(msg))
        assert (cmd.action, cmd.duration, cmd.profile, cmd.session) == (
            "start",
            600,
            None,
            None,
        )
    assert body["results"] == [
        {"device_id": d, "cmd_id": i, "run": None, "status": "sent", "reason": None}
        for d, i in zip((A, B, C), ids, strict=True)
    ]


def test_start_mit_neuer_session(client, publisher):
    response = post(
        client,
        {
            "devices": [A, B],
            "act": "start",
            "dur": None,
            "profile": "turbidity",
            "new_session": {"title": "Kalibrierung Becken 2", "variety": "calibration"},
        },
    )
    assert response.status_code == 200
    topic, session = publisher.sent[0]
    assert topic == SESSION_TOPIC
    assert (session["title"], session["variety"]) == (
        "Kalibrierung Becken 2",
        "calibration",
    )
    assert response.json()["session_id"] == session["id"]
    assert [msg["session"] for _, msg in publisher.sent[1:]] == [session["id"]] * 2


def test_session_scheitert_503_kein_befehl(client, publisher):
    publisher.failures[SESSION_TOPIC] = "Not authorized"
    response = post(
        client,
        {
            "devices": [A],
            "act": "start",
            "new_session": {"title": "x", "variety": "normal"},
        },
    )
    assert response.status_code == 503
    assert publisher.sent == []


def test_publish_scheitert_teilerfolg_200(client, publisher):
    publisher.failures[cmd_topic(B)] = "kein PUBACK vom Broker"
    response = post(client, {"devices": [A, B], "act": "start"})
    assert response.status_code == 200
    results = response.json()["results"]
    assert [r["status"] for r in results] == ["sent", "error"]
    assert results[1]["reason"] == "kein PUBACK vom Broker"
    assert results[1]["cmd_id"] is not None


@pytest.mark.parametrize("act", ["start", "stop"])
def test_broker_nicht_verbunden_503(client, publisher, runs, act):
    publisher.connected = False
    response = post(client, {"devices": [A], "act": act})
    assert response.status_code == 503
    assert response.json()["error"] == "Broker nicht verbunden"
    assert publisher.sent == []
    assert runs.asked == []


# Stopp (C-1) ---------------------------------------------------------------------------


def test_stop_nimmt_die_laufende_messreihe(client, publisher, runs):
    runs.runs = {A: 4, C: 12}
    response = post(client, {"devices": [A, B, C], "act": "stop"})
    assert response.status_code == 200
    assert runs.asked == [[A, B, C]]
    results = response.json()["results"]
    assert [(r["device_id"], r["status"], r["run"]) for r in results] == [
        (A, "sent", 4),
        (B, "no_active_run", None),
        (C, "sent", 12),
    ]
    assert results[1]["cmd_id"] is None
    assert [(t, m["act"], m["run"]) for t, m in publisher.sent] == [
        (cmd_topic(A), "stop", 4),
        (cmd_topic(C), "stop", 12),
    ]
    assert results[0]["cmd_id"] == publisher.sent[0][1]["id"]


def test_stop_mit_null_feldern_wie_vom_formular(client, publisher, runs):
    runs.runs = {A: 1}
    body = {"devices": [A], "act": "stop", "dur": None, "profile": None}
    response = post(client, body | {"new_session": None})
    assert response.status_code == 200
    assert response.json()["results"][0]["status"] == "sent"


def test_stop_ohne_db_503(client, publisher, runs):
    runs.down = True
    response = post(client, {"devices": [A], "act": "stop"})
    assert response.status_code == 503
    assert publisher.sent == []


# HTTP ----------------------------------------------------------------------------------


def test_keine_openapi_seiten(client):
    for path in ("/docs", "/redoc", "/openapi.json"):
        assert client.get(path).status_code == 404
    assert client.get("/commands").status_code == 405
