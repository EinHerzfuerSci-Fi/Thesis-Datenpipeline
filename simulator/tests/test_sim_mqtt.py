"""Gegen einen echten Broker: eigene Clients pro Pico und Laptop, Befehle, Last Will.

Auswählen mit ``-m integration``; Broker per ``PICOSIM_TEST_MQTT=host:port`` oder Docker.
"""

import threading
import time
from dataclasses import dataclass, field

import paho.mqtt.client as mqtt
import pytest

from picosim.scenarios import SCENARIOS
from picosim.scheduler import Pace
from picosim.world import MqttOptions, run_scenario

pytestmark = pytest.mark.integration


@dataclass
class Collector:
    """Hört auf ``thesis/#`` mit, wie später der MQTT-Ingestor."""

    options: MqttOptions
    received: list[mqtt.MQTTMessage] = field(default_factory=list)

    def __enter__(self) -> Collector:
        ready = threading.Event()
        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2, client_id="test-collector"
        )
        self.client.on_connect = lambda c, *_a: c.subscribe("thesis/#", qos=1)
        self.client.on_subscribe = lambda *_a: ready.set()
        self.client.on_message = self._on_message
        self.client.connect(self.options.host, self.options.port)
        self.client.loop_start()
        assert ready.wait(10)
        return self

    def _on_message(self, _c: mqtt.Client, _u: object, msg: mqtt.MQTTMessage) -> None:
        # Retained-Zustellungen beim Abonnieren stammen aus früheren Läufen auf demselben
        # Broker; live weitergeleitete Nachrichten tragen bei MQTT 3.1.1 retain = False.
        if not msg.retain:
            self.received.append(msg)

    def __exit__(self, *_exc: object) -> None:
        self.client.disconnect()
        self.client.loop_stop()

    def wait_for(self, count: int, timeout_s: float = 10.0) -> None:
        deadline = time.monotonic() + timeout_s
        while len(self.received) < count and time.monotonic() < deadline:
            time.sleep(0.05)


def _run(name: str, broker: MqttOptions, seed: int) -> tuple[Collector, list]:
    with Collector(broker) as collector:
        manifest = run_scenario(
            SCENARIOS[name], seed=seed, pace=Pace.FAST, speed=25.0, mqtt=broker
        )
        collector.wait_for(len(manifest.sent))
    return collector, manifest.sent


def test_every_sent_message_arrives_once(mqtt_broker: MqttOptions) -> None:
    collector, sent = _run("happy_path", mqtt_broker, seed=101)
    got = sorted((m.topic, bytes(m.payload)) for m in collector.received)
    assert got == sorted((s.topic, s.payload) for s in sent)


def test_last_will_reports_offline(mqtt_broker: MqttOptions) -> None:
    collector, sent = _run("reboot_mid_run", mqtt_broker, seed=102)
    (dev,) = {s.sender for s in sent if s.sender != "laptop"}
    status = [
        bytes(m.payload) for m in collector.received if m.topic == f"thesis/{dev}/status"
    ]
    assert status == [b"online", b"offline", b"online", b"offline"]


def test_cmd_all_reaches_each_pico_client(mqtt_broker: MqttOptions) -> None:
    collector, _ = _run("session_three_picos", mqtt_broker, seed=103)
    acks = [m.topic for m in collector.received if m.topic.endswith("/cmd/ack")]
    assert len(acks) == len(set(acks)) == 3


@pytest.mark.parametrize(
    ("name", "seed"),
    [("mqtt_outage", 104), ("duplicates_and_conflicts", 105), ("garbage", 106)],
)
def test_fault_scenarios_arrive_as_sent(
    mqtt_broker: MqttOptions, name: str, seed: int
) -> None:
    """Auch mit Störungen kommt beim Broker genau an, was ``sent`` nennt: nachgesendete
    Puffer, doppelte Bytes, kaputtes JSON, unbekanntes Topic (Broker ohne ACLs)."""
    collector, sent = _run(name, mqtt_broker, seed)
    got = sorted((m.topic, bytes(m.payload)) for m in collector.received)
    assert got == sorted((s.topic, s.payload) for s in sent)


def test_outage_reconnects_with_last_will(mqtt_broker: MqttOptions) -> None:
    collector, sent = _run("mqtt_outage", mqtt_broker, seed=107)
    steady = sent[0].sender
    status = [
        bytes(m.payload)
        for m in collector.received
        if m.topic == f"thesis/{steady}/status"
    ]
    assert status == [b"online", b"offline", b"online", b"offline"]
