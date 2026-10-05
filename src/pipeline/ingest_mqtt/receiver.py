"""MQTT-Seite des Ingestors: paho-Client mit MQTT v5 und ``manual_ack``.

Die Callbacks laufen im Netzwerkthread von paho. Sie legen nur ``Received`` bzw.
``IngestEvent`` in die Queue; geparst und geschrieben wird im Writer-Thread (ADR 0006,
I2). Bestätigt wird erst nach dem Commit über ``ack()``, und nur für Nachrichten der
aktuellen Verbindung: Packet-IDs gelten pro Verbindung und werden nach einem PUBACK
wiederverwendet (ADR 0006, I3).
"""

import logging
import queue
import threading
import time
from collections import deque
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Any

import paho.mqtt.client as mqtt
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties
from paho.mqtt.reasoncodes import ReasonCode

from pipeline.common.config.mqtt import MqttSettings
from pipeline.common.config.network import NetworkSettings
from pipeline.common.config.pipeline import (
    MQTT_CLIENT_ID,
    MQTT_KEEPALIVE_S,
    MQTT_RECEIVE_MAXIMUM,
    MQTT_RECONNECT_MAX_S,
    MQTT_RECONNECT_MIN_S,
    MQTT_SESSION_EXPIRY_S,
    MQTT_SUBSCRIPTION,
)
from pipeline.common.decode import decode_payload
from pipeline.ingest_mqtt import metrics
from pipeline.ingest_mqtt.items import IngestEvent, QueueItem, Received

log = logging.getLogger(__name__)

# MQTT v5: Eine andere Verbindung mit derselben Client-ID hat die Session übernommen.
SESSION_TAKEN_OVER = 142
# Mosquitto 2.1.2 schickt bei einer Übernahme ein DISCONNECT ohne Reason Code, das nach
# MQTT 5 als 0 ("Normal disconnection") gilt; nur das Broker-Log nennt den Grund. Ein
# Neustart des Brokers kommt dagegen nicht als DISCONNECT vom Server an (gemessen).
_TAKEOVER_CODES = frozenset({0, SESSION_TAKEN_OVER})


def is_session_taken_over(flags: mqtt.DisconnectFlags, reason_code: ReasonCode) -> bool:
    """Hat der Broker die Verbindung getrennt, weil eine andere sie übernommen hat?"""
    return flags.is_disconnect_packet_from_server and reason_code.value in _TAKEOVER_CODES


def _now() -> datetime:
    return datetime.now(UTC)


def new_client() -> mqtt.Client:
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=MQTT_CLIENT_ID,
        protocol=mqtt.MQTTv5,
        manual_ack=True,
    )
    # Gründe für Trennungen auf Protokollebene im selben Log (ADR 0004, D4).
    client.enable_logger()
    client.reconnect_delay_set(MQTT_RECONNECT_MIN_S, MQTT_RECONNECT_MAX_S)
    return client


class MqttReceiver:
    def __init__(
        self,
        network: NetworkSettings,
        items: queue.Queue[QueueItem],
        stopping: threading.Event,
        *,
        credentials: MqttSettings | None = None,
        client: mqtt.Client | None = None,
        now: Callable[[], datetime] = _now,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._network = network
        self._credentials = credentials
        self._items = items
        self._stopping = stopping
        self._now = now
        self._clock = clock

        # Schützt Verbindungsnummer, Zustand und die Liste unbestätigter Nachrichten.
        # ack() prüft und sendet unter dieser Sperre, damit paho nicht zwischen Prüfung
        # und PUBACK neu verbinden kann.
        self._lock = threading.Lock()
        self._connection = 0
        self._connected = False
        self._ever_connected = False
        # Empfangszeitpunkte (monotonic) unbestätigter QoS-1-Nachrichten der aktuellen
        # Verbindung, in Empfangsreihenfolge.
        self._pending: deque[float] = deque()

        self.disconnected = threading.Event()
        self.taken_over = threading.Event()

        self._client = client if client is not None else new_client()
        self._client.on_connect = self._on_connect
        self._client.on_connect_fail = self._on_connect_fail
        self._client.on_disconnect = self._on_disconnect
        self._client.on_message = self._on_message

    # Steuerung -------------------------------------------------------------------------

    def start(self) -> None:
        """Verbinden (asynchron, paho wiederholt selbst) und Netzwerkthread starten."""
        creds = self._credentials
        if creds is not None and creds.username and creds.password is not None:
            self._client.username_pw_set(
                creds.username, creds.password.get_secret_value()
            )
        props = Properties(PacketTypes.CONNECT)
        props.SessionExpiryInterval = MQTT_SESSION_EXPIRY_S
        props.ReceiveMaximum = MQTT_RECEIVE_MAXIMUM
        self._client.connect_async(
            self._network.mqtt_host,
            self._network.mqtt_port,
            keepalive=MQTT_KEEPALIVE_S,
            clean_start=False,
            properties=props,
        )
        self._client.loop_start()

    def disconnect(self, wait_s: float) -> None:
        """Geordnet trennen und höchstens ``wait_s`` auf ``on_disconnect`` warten.

        Die Session bleibt beim Broker (``SessionExpiryInterval``).
        """
        with self._lock:
            connected = self._connected
        self.disconnected.clear()
        self._client.disconnect()
        if connected and not self.disconnected.wait(wait_s):
            log.warning("Trennung nicht bestätigt", extra={"wait_s": wait_s})

    def loop_stop(self) -> None:
        self._client.loop_stop()

    # Bestätigung ------------------------------------------------------------------------

    def ack(self, received: Sequence[Received]) -> int:
        """PUBACK in Empfangsreihenfolge für Nachrichten der aktuellen Verbindung.

        Ältere stellt der Broker nach dem Wiederverbinden erneut zu. Liefert die Anzahl
        der gesendeten PUBACKs.
        """
        sent = 0
        with self._lock:
            if not self._connected:
                return 0
            for item in received:
                if item.connection != self._connection or item.qos == 0:
                    continue
                self._client.ack(item.mid, item.qos)
                sent += 1
                if self._pending:
                    self._pending.popleft()
        return sent

    def oldest_unacked_age(self) -> float:
        """Alter der ältesten unbestätigten Nachricht in Sekunden, 0 ohne solche."""
        with self._lock:
            return self._clock() - self._pending[0] if self._pending else 0.0

    # Callbacks (Netzwerkthread von paho) ------------------------------------------------

    def _on_connect(
        self,
        client: mqtt.Client,
        _userdata: Any,
        flags: mqtt.ConnectFlags,
        reason_code: ReasonCode,
        _properties: Properties | None,
    ) -> None:
        if reason_code.is_failure:
            log.warning(
                "Verbindungsversuch gescheitert", extra={"reason": str(reason_code)}
            )
            return
        ts = self._now()
        session_present = bool(flags.session_present)
        with self._lock:
            self._connection += 1
            self._connected = True
            self._pending.clear()
            reconnect = self._ever_connected
            self._ever_connected = True
            connection = self._connection

        metrics.CONNECTED.set(1)
        if reconnect:
            metrics.RECONNECTS.inc()
            if not session_present:
                metrics.SESSIONS_LOST.inc()
        self._items.put(
            IngestEvent(
                "connected", ts, str(reason_code), session_present=session_present
            )
        )
        # Bei jeder Verbindung abonnieren, auch mit Session: Der Broker stellt dann
        # info, alert und status retained erneut zu (architecture.md §4.1).
        client.subscribe(MQTT_SUBSCRIPTION, qos=1)
        log.info(
            "Mit dem Broker verbunden",
            extra={"session_present": session_present, "connection": connection},
        )
        if reconnect and not session_present:
            log.warning("Broker hat die Session verloren")

    def _on_connect_fail(self, _client: mqtt.Client, _userdata: Any) -> None:
        log.warning(
            "Verbindungsversuch gescheitert",
            extra={"mqtt": f"{self._network.mqtt_host}:{self._network.mqtt_port}"},
        )

    def _on_disconnect(
        self,
        client: mqtt.Client,
        _userdata: Any,
        flags: mqtt.DisconnectFlags,
        reason_code: ReasonCode,
        _properties: Properties | None,
    ) -> None:
        ts = self._now()
        with self._lock:
            self._connection += 1
            self._connected = False
            self._pending.clear()
        metrics.CONNECTED.set(0)
        self._items.put(IngestEvent("disconnected", ts, str(reason_code)))

        if is_session_taken_over(flags, reason_code):
            log.critical(
                "Session von anderer Instanz übernommen",
                extra={"reason": str(reason_code)},
            )
            self.taken_over.set()
            # Nicht neu verbinden, sonst trennen sich zwei Instanzen endlos gegenseitig.
            client.disconnect()
        elif self._stopping.is_set():
            log.info("Verbindung getrennt", extra={"reason": str(reason_code)})
        else:
            log.warning(
                "Verbindung unerwartet getrennt", extra={"reason": str(reason_code)}
            )
        self.disconnected.set()

    def _on_message(
        self, _client: mqtt.Client, _userdata: Any, msg: mqtt.MQTTMessage
    ) -> None:
        ts = self._now()
        received_at = self._clock()
        try:
            topic, topic_note = msg.topic, None
        except UnicodeDecodeError:
            # MQTT verlangt UTF-8; trotzdem nicht am Topic scheitern.
            decoded = decode_payload(msg._topic)
            topic, topic_note = decoded.text, f"Topic: {decoded.note}"
        with self._lock:
            connection = self._connection
            if msg.qos > 0:
                self._pending.append(received_at)
        self._items.put(
            Received(
                topic=topic,
                payload=msg.payload,
                ts_received=ts,
                dup=bool(msg.dup),
                retained=bool(msg.retain),
                mid=msg.mid,
                qos=msg.qos,
                connection=connection,
                received_at=received_at,
                topic_note=topic_note,
            )
        )
