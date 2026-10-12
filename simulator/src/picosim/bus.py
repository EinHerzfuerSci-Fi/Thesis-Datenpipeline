"""Transportwege: MQTT über einen echten Broker oder ein Bus im Prozess für Tests.

Jeder simulierte Pico und der simulierte Laptop haben eine eigene Verbindung
(:class:`PicoLink` bzw. :class:`LaptopLink`); bei MQTT also je einen eigenen Client mit
eigener Client-ID und, beim Pico, eigenem Last Will. Alles Gesendete landet zusätzlich in
:attr:`Bus.sent`, als Grundlage für Manifest und Dump; was Picos und Laptop vor den
Störungen erzeugt haben, in :attr:`Bus.generated`.

Ein Pico kann seine Verbindung verlieren, ohne auszugehen (``drop_connection``): Der Broker
veröffentlicht dann den Last Will; ``restore_connection`` verbindet neu.
"""

import functools
import logging
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Protocol

import paho.mqtt.client as mqtt

from picosim import topics
from picosim.faults import OK, Expect
from picosim.scheduler import Scheduler

log = logging.getLogger(__name__)

type CommandHandler = Callable[[str, bytes], None]

LAPTOP = "laptop"
# Simulierte Netzlaufzeit im Bus ohne Broker.
MEMORY_LATENCY_S = 0.005


@dataclass(frozen=True)
class Sent:
    """Eine gesendete Nachricht, wie sie auf dem Broker ankommt."""

    t: float
    """Simulationszeit beim Senden."""
    sender: str
    """``dev`` des Picos oder ``"laptop"``."""
    topic: str
    payload: bytes
    retain: bool
    will: bool = False
    """Last Will, vom Broker im Namen des Picos veröffentlicht."""
    expect: Expect = OK
    """Erwartetes Ergebnis in ``raw_processing``."""


@dataclass
class LinkStats:
    """Zähler für ``tele.mqtt``."""

    state: str = "DISCONNECTED"
    reconnects: int = 0
    pub_ok: int = 0
    pub_fail: int = 0


class PicoLink(Protocol):
    stats: LinkStats

    def connect(self) -> None: ...
    def publish(
        self, topic: str, payload: bytes, *, retain: bool, expect: Expect = OK
    ) -> None: ...
    def power_off(self) -> None: ...
    def drop_connection(self) -> None: ...
    def restore_connection(self) -> None: ...


class LaptopLink(Protocol):
    def publish(self, topic: str, payload: bytes, *, expect: Expect = OK) -> None: ...


class Bus(Protocol):
    scheduler: Scheduler
    sent: list[Sent]
    generated: list[Sent]
    """Nachrichten, wie Picos und Laptop sie erzeugt haben, vor den Störungen; in der
    Reihenfolge der Erzeugung."""
    delivers_async: bool
    """``True``, wenn Befehle über einen Broker laufen und der Scheduler auf ihre
    Zustellung warten muss (:meth:`Scheduler.expect`)."""

    def pico_link(self, dev: str, on_command: CommandHandler) -> PicoLink: ...
    def laptop_link(self) -> LaptopLink: ...
    def close(self) -> None: ...


# Bus im Prozess


@dataclass
class MemoryBus:
    """Ohne Broker: Befehle gehen direkt an die verbundenen Picos, deterministisch."""

    scheduler: Scheduler
    sent: list[Sent] = field(default_factory=list)
    generated: list[Sent] = field(default_factory=list)
    retained: dict[str, bytes] = field(default_factory=dict)
    delivers_async: bool = False
    _subscribers: dict[str, CommandHandler] = field(default_factory=dict)

    def pico_link(self, dev: str, on_command: CommandHandler) -> PicoLink:
        return _MemoryPicoLink(self, dev, on_command)

    def laptop_link(self) -> LaptopLink:
        return _MemoryLaptopLink(self)

    def close(self) -> None:
        pass

    def record(
        self,
        sender: str,
        topic: str,
        payload: bytes,
        *,
        retain: bool,
        will: bool = False,
        expect: Expect = OK,
    ) -> None:
        self.sent.append(
            Sent(self.scheduler.now, sender, topic, payload, retain, will, expect)
        )
        if retain:
            self.retained[topic] = payload
        self._route(topic, payload)

    def _route(self, topic: str, payload: bytes) -> None:
        name = topics.kind_of(topic)
        if name == "cmd_all":
            targets = list(self._subscribers.values())
        elif name == "cmd":
            handler = self._subscribers.get(topic.split("/")[1])
            targets = [handler] if handler else []
        else:
            return
        for handler in targets:
            self.scheduler.after(
                MEMORY_LATENCY_S, functools.partial(handler, topic, payload)
            )


@dataclass
class _MemoryPicoLink:
    bus: MemoryBus
    dev: str
    on_command: CommandHandler
    stats: LinkStats = field(default_factory=LinkStats)

    def connect(self) -> None:
        if self.stats.state == "CONNECTED":
            return
        self.stats.state = "CONNECTED"
        self.bus._subscribers[self.dev] = self.on_command
        self.bus.record(
            self.dev, topics.topic("status", self.dev), topics.STATUS_ONLINE, retain=True
        )

    def publish(
        self, topic: str, payload: bytes, *, retain: bool, expect: Expect = OK
    ) -> None:
        self.bus.record(self.dev, topic, payload, retain=retain, expect=expect)
        self.stats.pub_ok += 1

    def drop_connection(self) -> None:
        self.power_off()

    def restore_connection(self) -> None:
        self.stats.reconnects += 1
        self.connect()

    def power_off(self) -> None:
        if self.stats.state == "DISCONNECTED":
            return
        self.stats.state = "DISCONNECTED"
        self.bus._subscribers.pop(self.dev, None)
        self.bus.record(
            self.dev,
            topics.topic("status", self.dev),
            topics.STATUS_OFFLINE,
            retain=True,
            will=True,
        )


@dataclass
class _MemoryLaptopLink:
    bus: MemoryBus

    def publish(self, topic: str, payload: bytes, *, expect: Expect = OK) -> None:
        self.bus.record(LAPTOP, topic, payload, retain=False, expect=expect)


# MQTT


@dataclass
class MqttBus:
    """Echter Broker; jeder Pico und der Laptop mit eigenem Client."""

    scheduler: Scheduler
    host: str = "localhost"
    port: int = 1883
    keepalive_s: int = 30
    persistent_session: bool = True
    """Picos mit persistenter Session (``architecture.md`` §4.1). Befehle, die der Broker
    für einen ausgeschalteten Pico aufhebt, kommen dann beim nächsten Boot an."""
    connect_timeout_s: float = 10.0
    sent: list[Sent] = field(default_factory=list)
    generated: list[Sent] = field(default_factory=list)
    delivers_async: bool = True
    _laptop: _MqttLaptopLink | None = None

    def pico_link(self, dev: str, on_command: CommandHandler) -> PicoLink:
        return _MqttPicoLink(self, dev, on_command)

    def laptop_link(self) -> LaptopLink:
        if self._laptop is None:
            self._laptop = _MqttLaptopLink(self)
        return self._laptop

    def close(self) -> None:
        if self._laptop is not None:
            self._laptop.close()
            self._laptop = None

    def record(
        self,
        sender: str,
        topic: str,
        payload: bytes,
        *,
        retain: bool,
        will: bool = False,
        expect: Expect = OK,
    ) -> None:
        self.sent.append(
            Sent(self.scheduler.now, sender, topic, payload, retain, will, expect)
        )

    def new_client(self, client_id: str, *, clean_session: bool) -> mqtt.Client:
        client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=client_id,
            clean_session=clean_session,
            protocol=mqtt.MQTTv311,
        )
        client.reconnect_delay_set(min_delay=1, max_delay=30)
        return client


class _MqttPicoLink:
    def __init__(self, bus: MqttBus, dev: str, on_command: CommandHandler) -> None:
        self.bus = bus
        self.dev = dev
        self.on_command = on_command
        self.stats = LinkStats()
        self._client: mqtt.Client | None = None
        self._connected_once = False
        # Während connect(): "online" trägt connect() selbst ein, on_connect nur bei
        # Neuverbindungen, die paho von sich aus macht.
        self._in_connect = False
        # Unbestätigte QoS-1-Nachrichten (mid). paho ruft on_publish unter seinem eigenen
        # Lock auf; publish() darf deshalb nicht unter self._acks laufen. Ein PUBACK, der vor
        # dem Eintrag ankommt, landet in _acked_early.
        self._acks = threading.Condition()
        self._unacked: set[int] = set()
        self._acked_early: set[int] = set()

    def _track(self, mid: int) -> None:
        with self._acks:
            if mid in self._acked_early:
                self._acked_early.discard(mid)
            else:
                self._unacked.add(mid)

    def _acked(self, mid: int) -> None:
        with self._acks:
            if mid in self._unacked:
                self._unacked.discard(mid)
                self._acks.notify_all()
            else:
                self._acked_early.add(mid)

    def connect(self) -> None:
        ready = threading.Event()
        client = self.bus.new_client(
            f"pico-{self.dev}", clean_session=not self.bus.persistent_session
        )
        status = topics.topic("status", self.dev)
        client.will_set(status, topics.STATUS_OFFLINE, qos=topics.QOS, retain=True)

        def on_connect(
            c: mqtt.Client, _u: object, _f: object, rc: mqtt.ReasonCode, _p: object
        ) -> None:
            if rc.is_failure:
                log.error("Pico %s: Verbindung abgelehnt: %s", self.dev, rc)
                return
            if self._connected_once:
                self.stats.reconnects += 1
            self._connected_once = True
            self.stats.state = "CONNECTED"
            c.subscribe(
                [
                    (topics.topic("cmd", self.dev), topics.QOS),
                    (topics.topic("cmd_all"), topics.QOS),
                ]
            )
            self._track(
                c.publish(status, topics.STATUS_ONLINE, qos=topics.QOS, retain=True).mid
            )
            if not self._in_connect:
                self.bus.record(self.dev, status, topics.STATUS_ONLINE, retain=True)

        def on_subscribe(*_args: object) -> None:
            ready.set()

        def on_disconnect(*_args: object) -> None:
            self.stats.state = "DISCONNECTED"

        def on_publish(_c: mqtt.Client, _u: object, mid: int, *_args: object) -> None:
            self.stats.pub_ok += 1
            self._acked(mid)

        def on_message(_c: mqtt.Client, _u: object, msg: mqtt.MQTTMessage) -> None:
            self.bus.scheduler.post(
                functools.partial(self.on_command, msg.topic, bytes(msg.payload))
            )

        client.on_connect = on_connect
        client.on_subscribe = on_subscribe
        client.on_disconnect = on_disconnect
        client.on_publish = on_publish
        client.on_message = on_message
        self._in_connect = True
        try:
            client.connect(self.bus.host, self.bus.port, keepalive=self.bus.keepalive_s)
            client.loop_start()
            if not ready.wait(self.bus.connect_timeout_s):
                client.loop_stop()
                msg = f"Pico {self.dev}: keine Verbindung zu {self.bus.host}:{self.bus.port}"
                raise ConnectionError(msg)
        finally:
            self._in_connect = False
        self._client = client
        self.bus.record(self.dev, status, topics.STATUS_ONLINE, retain=True)

    def publish(
        self, topic: str, payload: bytes, *, retain: bool, expect: Expect = OK
    ) -> None:
        if self._client is None:
            self.stats.pub_fail += 1
            return
        info = self._client.publish(topic, payload, qos=topics.QOS, retain=retain)
        # Bei NO_CONN hält paho QoS-1-Nachrichten und sendet sie nach dem Reconnect.
        if info.rc not in (mqtt.MQTT_ERR_SUCCESS, mqtt.MQTT_ERR_NO_CONN):
            self.stats.pub_fail += 1
            return
        self.bus.record(self.dev, topic, payload, retain=retain, expect=expect)
        self._track(info.mid)

    def drop_connection(self) -> None:
        """Verbindung weg, Pico läuft weiter: wie :meth:`power_off`, der Broker meldet
        ``offline``."""
        self.power_off()

    def restore_connection(self) -> None:
        """Neu verbinden; ``reconnects`` zählt mit (``tele.mqtt``)."""
        self.connect()

    def power_off(self) -> None:
        """Strom weg: offene Nachrichten noch zustellen (höchstens ``connect_timeout_s``),
        dann Socket ohne DISCONNECT schließen, damit der Broker den Last Will veröffentlicht."""
        client, self._client = self._client, None
        if client is None:
            return
        deadline = time.monotonic() + self.bus.connect_timeout_s
        with self._acks:
            while self._unacked and (remaining := deadline - time.monotonic()) > 0:
                self._acks.wait(remaining)
            if self._unacked:
                log.warning(
                    "Pico %s: %d Nachricht(en) unbestätigt beim Ausschalten",
                    self.dev,
                    len(self._unacked),
                )
        client.loop_stop()
        sock = client.socket()
        if sock is not None:
            sock.close()
        self.stats.state = "DISCONNECTED"
        self.bus.record(
            self.dev,
            topics.topic("status", self.dev),
            topics.STATUS_OFFLINE,
            retain=True,
            will=True,
        )


class _MqttLaptopLink:
    def __init__(self, bus: MqttBus) -> None:
        self.bus = bus
        ready = threading.Event()
        self._client = bus.new_client(
            f"picosim-laptop-{uuid.uuid4().hex[:8]}", clean_session=True
        )
        self._client.on_connect = lambda *_args: ready.set()
        self._client.connect(bus.host, bus.port, keepalive=bus.keepalive_s)
        self._client.loop_start()
        if not ready.wait(bus.connect_timeout_s):
            self._client.loop_stop()
            msg = f"Laptop: keine Verbindung zu {bus.host}:{bus.port}"
            raise ConnectionError(msg)

    def publish(self, topic: str, payload: bytes, *, expect: Expect = OK) -> None:
        self.bus.record(LAPTOP, topic, payload, retain=False, expect=expect)
        info = self._client.publish(topic, payload, qos=topics.QOS, retain=False)
        info.wait_for_publish(timeout=self.bus.connect_timeout_s)

    def close(self) -> None:
        self._client.disconnect()
        self._client.loop_stop()
