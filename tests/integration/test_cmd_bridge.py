"""Befehls-Bridge gegen echten Broker und echte Rohdaten-DB
(docs/adr/0011-befehls-bridge.md, C-1, D-1, D-2, F-a)."""

import json
import socket
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from typing import Any

import paho.mqtt.client as mqtt
import psycopg
import pytest
from containers import (
    MQTT_OTHER_PICO,
    MQTT_PASSWORDS,
    MQTT_PICO,
    Broker,
    RawDb,
    free_port,
)
from services import Service, launch, wait_until

from pipeline.cmd_bridge.runs import RunLookup
from pipeline.common.config.mqtt import MqttSettings
from pipeline.common.config.network import NetworkSettings
from pipeline.control.commands import new_session, new_start
from pipeline.control.publisher import CommandPublisher

pytestmark = pytest.mark.integration

PICO, OTHER = MQTT_PICO, MQTT_OTHER_PICO
TOKEN = "integration-token-0123456789"  # noqa: S105 (Test-Token)
THIRD = "bbbbbbbbbbbbbbbb"
FOURTH = "cccccccccccccccc"


# DB-Rolle cmd_bridge (D-2) -------------------------------------------------------------


def insert_runs(raw_db: RawDb) -> None:
    """PICO: running (Run 3, ältere 2 aborted); OTHER: overdue; THIRD: finished; FOURTH:
    aborted durch einen neuen Boot."""
    with raw_db.connect() as conn:
        for device in (PICO, OTHER, THIRD, FOURTH):
            conn.execute(
                "INSERT INTO devices (device_id, first_seen) VALUES (%s, now())",
                (device,),
            )
            conn.execute(
                "INSERT INTO boots (device_id, boot_id, is_placeholder, created_at,"
                " ts_anchor) VALUES (%s, 1, true, now(), now())",
                (device,),
            )

        # (device_id, run_id, planned_duration_s, Alter, state, end_reason)
        runs = [
            (PICO, 2, None, "0", "running", None),
            (PICO, 3, 600, "0", "running", None),
            (OTHER, 5, 1, "1 hour", "running", None),
            (THIRD, 1, None, "0", "running", None),
            (FOURTH, 1, None, "0", "running", None),
        ]
        for row in runs:
            conn.execute(
                "INSERT INTO runs (device_id, run_id, boot_id, is_placeholder, created_at,"
                " planned_duration_s, state, end_reason)"
                " VALUES (%s, %s, 1, true, now() - %s::interval, %s, %s, %s)",
                (row[0], row[1], row[3], row[2], row[4], row[5]),
            )
        conn.execute(
            "UPDATE runs SET state = 'finished', end_reason = 'duration', ts_end = now(),"
            " ts_quality_end = 'synced', uptime_end_ms = 1000, seq_end = 0, n_data = 0"
            " WHERE device_id = %s",
            (THIRD,),
        )
        conn.execute(
            "INSERT INTO boots (device_id, boot_id, is_placeholder, created_at, ts_anchor)"
            " VALUES (%s, 2, true, now(), now())",
            (FOURTH,),
        )


def test_cmd_bridge_liest_nur_runs_current(raw_db):
    insert_runs(raw_db)
    with raw_db.connect("cmd_bridge") as conn:
        assert conn.execute("SELECT count(*) FROM runs_current").fetchone() == (5,)
    for statement in (
        "SELECT 1 FROM runs",
        "SELECT 1 FROM raw_messages",
        "SELECT 1 FROM devices",
        "SELECT 1 FROM commands",
        "INSERT INTO devices (device_id, first_seen) VALUES ('dddddddddddddddd', now())",
    ):
        with (
            pytest.raises(psycopg.errors.InsufficientPrivilege),
            raw_db.connect("cmd_bridge") as conn,
        ):
            conn.execute(statement)


def test_cmd_bridge_nicht_in_default_privileges(raw_db):
    """Eine neue Tabelle des migrator darf cmd_bridge nicht lesen (D-2)."""
    with raw_db.connect() as conn:
        conn.execute("CREATE TABLE test_neue_tabelle (x int)")
    try:
        with (
            pytest.raises(psycopg.errors.InsufficientPrivilege),
            raw_db.connect("cmd_bridge") as conn,
        ):
            conn.execute("SELECT * FROM test_neue_tabelle")
        with raw_db.connect("grafana_ro") as conn:
            conn.execute("SELECT * FROM test_neue_tabelle")
    finally:
        with raw_db.connect() as conn:
            conn.execute("DROP TABLE test_neue_tabelle")


def test_laufende_messreihen(raw_db):
    insert_runs(raw_db)
    lookup = RunLookup(raw_db.network(), raw_db.settings("cmd_bridge"))
    devices = [PICO, OTHER, THIRD, FOURTH, "eeeeeeeeeeeeeeee"]
    assert lookup.active_runs(devices) == {PICO: 3, OTHER: 5}


# Publisher am Broker (D-1, F-a) --------------------------------------------------------


@pytest.fixture
def bridge_mqtt(auth_broker: Broker) -> MqttSettings:
    return MqttSettings(
        auth="on", username="cmd-bridge", password=MQTT_PASSWORDS["cmd-bridge"]
    )


@pytest.fixture
def listener(auth_broker: Broker) -> Iterator[list[mqtt.MQTTMessage]]:
    """Benutzer laptop mit MQTT v5 auf thesis/#; sieht die Message Expiry."""
    received: list[mqtt.MQTTMessage] = []
    ready = threading.Event()
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"listener-{time.monotonic_ns()}",
        protocol=mqtt.MQTTv5,
    )
    client.username_pw_set("laptop", MQTT_PASSWORDS["laptop"])
    client.on_message = lambda _c, _u, msg: received.append(msg)
    client.on_subscribe = lambda *_a: ready.set()
    client.on_connect = lambda c, *_a: c.subscribe("thesis/#", qos=1)
    client.connect(auth_broker.host, auth_broker.port)
    client.loop_start()
    assert ready.wait(5)
    yield received
    client.disconnect()
    client.loop_stop()


@pytest.fixture
def publisher(
    auth_broker: Broker, bridge_mqtt: MqttSettings
) -> Iterator[CommandPublisher]:
    network = NetworkSettings(mqtt_host=auth_broker.host, mqtt_port=auth_broker.port)
    pub = CommandPublisher(
        network, "test-cmd-bridge", expiry_s=60, credentials=bridge_mqtt
    )
    pub.start()
    assert pub.wait_connected(5)
    yield pub
    pub.stop()


def test_befehl_mit_expiry_session_ohne(publisher, listener):
    session = new_session("Test", "functional")
    assert publisher.send_session(session).ok
    cmd = new_start(duration=60, profile=None, session=session.id)
    result = publisher.send_cmd(PICO, cmd)
    assert result.ok
    wait_until(lambda: len(listener) == 2, 5, "Session und Befehl beim Mitleser")
    by_topic = {msg.topic: msg for msg in listener}

    sent_cmd = by_topic[f"thesis/{PICO}/cmd"]
    assert json.loads(sent_cmd.payload)["id"] == cmd.id
    assert not sent_cmd.retain
    assert sent_cmd.qos == 1
    # Restlaufzeit beim Weiterleiten, höchstens der gesetzte Wert.
    assert 55 <= sent_cmd.properties.MessageExpiryInterval <= 60

    sent_session = by_topic["thesis/laptop/session"]
    assert not hasattr(sent_session.properties, "MessageExpiryInterval")


def test_ohne_abonnenten_gilt_als_gesendet(publisher):
    """PUBACK 16 „No matching subscribers“ ist Erfolg (D-1)."""
    result = publisher.send_cmd(
        OTHER, new_start(duration=None, profile=None, session=None)
    )
    assert result.ok
    assert result.reason == "No matching subscribers"


def test_alle_vom_broker_abgelehnt(publisher, listener):
    result = publisher.send_cmd(
        "all", new_start(duration=None, profile=None, session=None)
    )
    assert not result.ok
    assert result.reason == "Not authorized"
    time.sleep(0.5)
    assert listener == []


# Dienst als Subprozess -----------------------------------------------------------------


@pytest.fixture
def start_bridge(
    raw_db: RawDb, auth_broker: Broker, tmp_path
) -> Iterator[Callable[[], tuple[Service, int]]]:
    started: list[Service] = []

    def start() -> tuple[Service, int]:
        metrics_port, http_port = free_port(), free_port()
        env = raw_db.env("cmd_bridge") | {
            "MQTT_HOST": auth_broker.host,
            "MQTT_PORT": str(auth_broker.port),
            "MQTT_AUTH": "on",
            "MQTT_USERNAME": "cmd-bridge",
            "MQTT_PASSWORD": MQTT_PASSWORDS["cmd-bridge"],
            "METRICS_PORT": str(metrics_port),
            "CMD_BRIDGE_PORT": str(http_port),
            "CMD_BRIDGE_TOKEN": TOKEN,
            "CMD_EXPIRY_S": "30",
        }
        service = launch(
            "pipeline.cmd_bridge", env, tmp_path / "bridge.jsonl", metrics_port
        )
        started.append(service)
        wait_until(lambda: _port_open(metrics_port), what="Metrik-Port der Bridge")
        wait_until(
            lambda: service.metric("pipeline_cmd_mqtt_connected") == 1,
            what="Bridge mit dem Broker verbunden",
        )
        wait_until(lambda: _port_open(http_port), what="HTTP-Port der Bridge")
        return service, http_port

    yield start
    for service in started:
        if service.proc.poll() is None:
            service.kill()


def _port_open(port: int) -> bool:
    with socket.socket() as sock:
        return sock.connect_ex(("127.0.0.1", port)) == 0


def call(
    port: int, body: dict[str, Any], token: str = TOKEN
) -> tuple[int, dict[str, Any]]:
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/commands",
        data=json.dumps(body).encode(),
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:  # noqa: S310
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def test_dienst_start_und_stop(start_bridge, raw_db, listener):
    insert_runs(raw_db)
    service, port = start_bridge()

    status, body = call(
        port,
        {
            "devices": [PICO, OTHER],
            "act": "start",
            "dur": 600,
            "profile": None,
            "new_session": {"title": "Ende-zu-Ende", "variety": "normal"},
        },
    )
    assert status == 200, body
    assert [r["status"] for r in body["results"]] == ["sent", "sent"]
    wait_until(lambda: len(listener) == 3, 5, "Session und zwei Befehle")
    assert [m.topic for m in listener] == [
        "thesis/laptop/session",
        f"thesis/{PICO}/cmd",
        f"thesis/{OTHER}/cmd",
    ]
    assert listener[1].properties.MessageExpiryInterval <= 30

    status, body = call(port, {"devices": [PICO, THIRD], "act": "stop"})
    assert status == 200, body
    assert [(r["status"], r["run"]) for r in body["results"]] == [
        ("sent", 3),
        ("no_active_run", None),
    ]

    wrong = "falsch-falsch"
    assert call(port, {"devices": [PICO], "act": "stop"}, token=wrong)[0] == 401
    assert call(port, {"devices": ["all"], "act": "start"})[0] == 400
    assert service.metric('pipeline_cmd_commands_total{act="start",result="sent"}') == 2

    assert service.stop() == 0
    logs = service.logs()
    assert any(line["msg"] == "Befehl gesendet" for line in logs)
    # Das Token steht in keiner Log-Zeile.
    assert TOKEN not in service.log_path.read_text(encoding="utf-8")
