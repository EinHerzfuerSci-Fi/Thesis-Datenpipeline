"""Zugriffsschutz des Brokers: Anmeldung und ACLs aus ``infra/mosquitto/acl``
(docs/adr/0007-mqtt-zugriff.md), außerdem die Schalter in ``start.sh``."""

import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field

import paho.mqtt.client as mqtt
import pytest
from containers import (
    MQTT_OTHER_PICO,
    MQTT_PASSWORDS,
    MQTT_PICO,
    Broker,
    start_broker,
)
from paho.mqtt.properties import Properties
from paho.mqtt.reasoncodes import ReasonCode

pytestmark = pytest.mark.integration

PICO, OTHER = MQTT_PICO, MQTT_OTHER_PICO


@dataclass
class Client:
    """MQTT-v5-Client, der Antworten des Brokers (PUBACK, SUBACK) festhält."""

    client: mqtt.Client
    connect_reason: str = ""
    received: list[str] = field(default_factory=list)

    def publish(self, topic: str) -> str:
        done = threading.Event()
        result: dict[str, str] = {}

        def on_publish(_c, _u, _mid, reason: ReasonCode, _p: Properties) -> None:
            result["reason"] = str(reason)
            done.set()

        self.client.on_publish = on_publish
        self.client.publish(topic, b"x", qos=1)
        assert done.wait(5)
        return result["reason"]

    def subscribe(self, topic: str) -> None:
        done = threading.Event()
        self.client.on_subscribe = lambda *_a: done.set()
        self.client.subscribe(topic, qos=1)
        assert done.wait(5)


@contextmanager
def connected(
    broker: Broker, user: str | None, password: str | None = None
) -> Iterator[Client]:
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"test-{user}-{time.monotonic_ns()}",
        protocol=mqtt.MQTTv5,
    )
    if user is not None:
        client.username_pw_set(
            user, password if password is not None else MQTT_PASSWORDS[user]
        )
    wrapper = Client(client)
    ready = threading.Event()

    def on_connect(_c, _u, _f, reason: ReasonCode, _p) -> None:
        wrapper.connect_reason = str(reason)
        ready.set()

    client.on_connect = on_connect
    client.on_message = lambda _c, _u, msg: wrapper.received.append(msg.topic)
    client.connect(broker.host, broker.port)
    client.loop_start()
    try:
        assert ready.wait(5)
        yield wrapper
    finally:
        client.disconnect()
        client.loop_stop()


def test_anmeldung_pflicht(auth_broker):
    with connected(auth_broker, None) as anonymous:
        assert anonymous.connect_reason == "Not authorized"
    with connected(auth_broker, PICO, "falsches-pw") as wrong:
        assert wrong.connect_reason == "Not authorized"
    with connected(auth_broker, PICO) as pico:
        assert pico.connect_reason == "Success"


def test_pico_schreibt_nur_unter_eigener_id(auth_broker):
    with connected(auth_broker, PICO) as pico:
        for kind in ("data", "tele", "err", "log", "info", "run", "status", "cmd/ack"):
            assert pico.publish(f"thesis/{PICO}/{kind}") in (
                "Success",
                "No matching subscribers",
            )
        assert pico.publish(f"thesis/{PICO}/alert/temp_high") in (
            "Success",
            "No matching subscribers",
        )
        assert pico.publish(f"thesis/{OTHER}/data") == "Not authorized"
        assert pico.publish(f"thesis/{PICO}/cmd") == "Not authorized"
        assert pico.publish("thesis/laptop/tag") == "Not authorized"


def test_pico_bekommt_nur_eigene_befehle(auth_broker):
    with connected(auth_broker, PICO) as pico, connected(auth_broker, "laptop") as laptop:
        # Das Abo auf thesis/# nimmt der Broker an, stellt aber nur Erlaubtes zu.
        pico.subscribe("thesis/#")
        for topic in (f"thesis/{OTHER}/cmd", f"thesis/{PICO}/cmd", "thesis/all/cmd"):
            assert laptop.publish(topic) == "Success"
        laptop.publish("thesis/laptop/tag")
        time.sleep(1)
    assert sorted(pico.received) == sorted([f"thesis/{PICO}/cmd", "thesis/all/cmd"])


def test_ingestor_liest_alles_schreibt_nichts(auth_broker):
    with (
        connected(auth_broker, "ingestor") as ingestor,
        connected(auth_broker, PICO) as pico,
    ):
        ingestor.subscribe("thesis/+/#")
        pico.publish(f"thesis/{PICO}/data")
        time.sleep(1)
        assert ingestor.received == [f"thesis/{PICO}/data"]
        assert ingestor.publish(f"thesis/{PICO}/data") == "Not authorized"


def test_laptop_rechte(auth_broker):
    with connected(auth_broker, "laptop") as laptop, connected(auth_broker, PICO) as pico:
        laptop.subscribe("thesis/#")
        for topic in (
            f"thesis/{PICO}/cmd",
            "thesis/all/cmd",
            "thesis/laptop/session",
            "thesis/laptop/annotation",
            "thesis/laptop/tag",
        ):
            assert laptop.publish(topic) == "Success"
        assert laptop.publish(f"thesis/{PICO}/data") == "Not authorized"
        pico.publish(f"thesis/{PICO}/cmd/ack")
        time.sleep(1)
        # Liest mit: eigene Befehle und die Rückmeldung des Picos.
        assert f"thesis/{PICO}/cmd/ack" in laptop.received


def test_fremder_last_will_wird_verworfen(auth_broker):
    with connected(auth_broker, "ingestor") as ingestor:
        ingestor.subscribe("thesis/+/status")
        for will in (f"thesis/{OTHER}/status", f"thesis/{PICO}/status"):
            client = mqtt.Client(
                mqtt.CallbackAPIVersion.VERSION2,
                client_id=f"will-{time.monotonic_ns()}",
                protocol=mqtt.MQTTv5,
                reconnect_on_failure=False,
            )
            client.username_pw_set(PICO, MQTT_PASSWORDS[PICO])
            client.will_set(will, b"offline", qos=1)
            client.connect(auth_broker.host, auth_broker.port)
            client.loop_start()
            time.sleep(0.5)
            sock = client.socket()
            assert sock is not None
            sock.close()  # Verbindung abreißen: Last Will
            time.sleep(0.5)
            client.loop_stop()
        time.sleep(1)
    assert ingestor.received == [f"thesis/{PICO}/status"]


def test_healthcheck_liest_nur_uptime(auth_broker):
    with connected(auth_broker, "healthcheck") as health:
        health.subscribe("$SYS/broker/uptime")
        health.subscribe("thesis/#")
        with connected(auth_broker, PICO) as pico:
            pico.publish(f"thesis/{PICO}/data")
        time.sleep(1.5)
    assert health.received
    assert all(topic == "$SYS/broker/uptime" for topic in health.received)


def _exit_code(container) -> tuple[int, str]:
    wrapped = container.get_wrapped_container()
    result = wrapped.wait(timeout=20)
    return result["StatusCode"], wrapped.logs().decode()


def test_start_ohne_passwortdatei_bricht_ab():
    container, _port = start_broker(auth="on")
    with container:
        code, logs = _exit_code(container)
    assert code == 1
    assert "mqtt-users" in logs


def test_unbekannter_schalter_bricht_ab():
    container, _port = start_broker(auth="vielleicht")
    with container:
        code, logs = _exit_code(container)
    assert code == 1
    assert "MQTT_AUTH=vielleicht ist unbekannt" in logs


def test_ohne_anmeldung_mit_warnung():
    container, port = start_broker(auth="off")
    with container:
        time.sleep(1.5)
        logs = container.get_wrapped_container().logs().decode()
        assert "WARNUNG: MQTT_AUTH=off" in logs
        broker = Broker("127.0.0.1", port, container)
        with connected(broker, None) as anonymous:
            assert anonymous.connect_reason == "Success"


def test_cmd_bridge_rechte(auth_broker):
    """ADR 0011, D-1: einzelne Picos und neue Sessions; deny auf thesis/all/cmd."""
    with (
        connected(auth_broker, "cmd-bridge") as bridge,
        connected(auth_broker, "laptop") as laptop,
    ):
        laptop.subscribe("thesis/#")
        bridge.subscribe("thesis/#")
        assert bridge.publish(f"thesis/{PICO}/cmd") == "Success"
        assert bridge.publish(f"thesis/{OTHER}/cmd") == "Success"
        assert bridge.publish("thesis/laptop/session") == "Success"
        for topic in (
            "thesis/all/cmd",
            "thesis/laptop/annotation",
            "thesis/laptop/tag",
            f"thesis/{PICO}/data",
            f"thesis/{PICO}/cmd/ack",
        ):
            assert bridge.publish(topic) == "Not authorized", topic
        time.sleep(1)
    # Liest nichts, auch nicht die eigenen Befehle.
    assert bridge.received == []
    assert "thesis/all/cmd" not in laptop.received
