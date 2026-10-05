import queue
import threading
from datetime import UTC, datetime

import paho.mqtt.client as mqtt
import pytest
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.reasoncodes import ReasonCode

from pipeline.common.config.network import NetworkSettings
from pipeline.ingest_mqtt.items import IngestEvent, QueueItem, Received
from pipeline.ingest_mqtt.receiver import MqttReceiver

DEV = "e6614103e7a1b2c3"


class FakeClient:
    """Nimmt die Aufrufe des Receivers auf, statt mit einem Broker zu sprechen."""

    def __init__(self) -> None:
        self.acks: list[int] = []
        self.subscriptions: list[str] = []
        self.disconnects = 0

    def ack(self, mid: int, qos: int) -> None:
        assert qos == 1
        self.acks.append(mid)

    def subscribe(self, topic: str, qos: int) -> None:
        self.subscriptions.append(topic)

    def disconnect(self) -> None:
        self.disconnects += 1

    def loop_stop(self) -> None:
        pass


class Clock:
    def __init__(self) -> None:
        self.t = 100.0

    def __call__(self) -> float:
        return self.t


def make(clock: Clock | None = None):
    client = FakeClient()
    items: queue.Queue[QueueItem] = queue.Queue()
    stopping = threading.Event()
    receiver = MqttReceiver(
        NetworkSettings(),
        items,
        stopping,
        client=client,  # ty: ignore[invalid-argument-type]
        now=lambda: datetime(2026, 10, 5, tzinfo=UTC),
        clock=clock or Clock(),
    )
    return receiver, client, items, stopping


def connect(receiver: MqttReceiver, *, session_present: bool = True) -> None:
    receiver._on_connect(
        receiver._client,
        None,
        mqtt.ConnectFlags(session_present=session_present),
        ReasonCode(PacketTypes.CONNACK, "Success"),
        None,
    )


def disconnect(
    receiver: MqttReceiver,
    client: FakeClient,
    code: int = 128,
    *,
    from_server: bool = False,
) -> None:
    receiver._on_disconnect(
        client,  # ty: ignore[invalid-argument-type]
        None,
        mqtt.DisconnectFlags(is_disconnect_packet_from_server=from_server),
        ReasonCode(PacketTypes.DISCONNECT, identifier=code),
        None,
    )


def message(
    receiver: MqttReceiver, mid: int, *, qos: int = 1, topic: bytes | None = None
):
    msg = mqtt.MQTTMessage(mid, topic or f"thesis/{DEV}/data".encode())
    msg.payload = b"{}"
    msg.qos = qos
    receiver._on_message(None, None, msg)  # ty: ignore[invalid-argument-type]


def drain(items: queue.Queue[QueueItem]) -> list[QueueItem]:
    out = []
    while not items.empty():
        out.append(items.get_nowait())
    return out


def received_of(items: queue.Queue[QueueItem]) -> list[Received]:
    return [i for i in drain(items) if isinstance(i, Received)]


def test_ack_in_empfangsreihenfolge():
    receiver, client, items, _ = make()
    connect(receiver)
    for mid in (3, 1, 2):
        message(receiver, mid)
    assert receiver.ack(received_of(items)) == 3
    assert client.acks == [3, 1, 2]


def test_ack_nur_fuer_die_aktuelle_verbindung():
    receiver, client, items, _ = make()
    connect(receiver)
    message(receiver, 1)
    old = received_of(items)
    disconnect(receiver, client)
    connect(receiver)
    # Der Broker stellt mid 1 erneut zu und vergibt mid 2 neu.
    message(receiver, 1)
    message(receiver, 2)
    new = received_of(items)
    assert receiver.ack(old + new) == 2
    assert client.acks == [1, 2]
    assert [r.connection for r in old + new] == [1, 3, 3]


def test_ohne_verbindung_kein_ack():
    receiver, client, items, _ = make()
    connect(receiver)
    message(receiver, 1)
    batch = received_of(items)
    disconnect(receiver, client)
    assert receiver.ack(batch) == 0
    assert client.acks == []


def test_qos0_wird_nicht_bestaetigt():
    receiver, _client, items, _ = make()
    connect(receiver)
    message(receiver, 0, qos=0)
    assert receiver.ack(received_of(items)) == 0
    assert receiver.oldest_unacked_age() == 0


def test_ereignisse_in_der_queue():
    receiver, client, items, _ = make()
    connect(receiver, session_present=False)
    disconnect(receiver, client, code=0)
    events = [i for i in drain(items) if isinstance(i, IngestEvent)]
    assert [(e.event, e.session_present) for e in events] == [
        ("connected", False),
        ("disconnected", None),
    ]
    assert client.subscriptions == ["thesis/+/#"]


@pytest.mark.parametrize("code", [142, 0])
def test_session_uebernommen_beendet(code):
    # Mosquitto 2.1.2 schickt bei einer Übernahme ein DISCONNECT ohne Reason Code (0).
    receiver, client, _items, _ = make()
    connect(receiver)
    disconnect(receiver, client, code=code, from_server=True)
    assert receiver.taken_over.is_set()
    assert client.disconnects == 1


@pytest.mark.parametrize(("code", "from_server"), [(128, False), (0, False), (139, True)])
def test_andere_trennungen_ohne_uebernahme(code, from_server):
    # Broker-Neustart: kein DISCONNECT vom Server (128); 139 = Server fährt herunter.
    receiver, client, _items, _ = make()
    connect(receiver)
    disconnect(receiver, client, code=code, from_server=from_server)
    assert not receiver.taken_over.is_set()
    assert client.disconnects == 0


def test_alter_der_aeltesten_unbestaetigten():
    clock = Clock()
    receiver, client, items, _ = make(clock)
    connect(receiver)
    message(receiver, 1)
    clock.t += 5
    message(receiver, 2)
    clock.t += 1
    assert receiver.oldest_unacked_age() == 6
    batch = received_of(items)
    receiver.ack(batch[:1])
    assert receiver.oldest_unacked_age() == 1
    # Nach einer Neuverbindung stellt der Broker Unbestätigtes neu zu.
    disconnect(receiver, client)
    connect(receiver)
    assert receiver.oldest_unacked_age() == 0


def test_topic_ohne_gueltiges_utf8():
    receiver, _client, items, _ = make()
    connect(receiver)
    message(receiver, 1, topic=b"thesis/\xff/data")
    (r,) = received_of(items)
    assert r.topic == "thesis/�/data"
    assert r.topic_note == "Topic: 1 ungültige UTF-8-Folgen durch U+FFFD ersetzt"
