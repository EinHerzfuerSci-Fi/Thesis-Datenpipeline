"""Befehle und Sessions per MQTT v5 senden (ADR 0011, C, F-a, H).

QoS 1, nie retained. Befehle tragen eine Message Expiry (``CMD_EXPIRY_S``), damit ein
offline Pico sie nicht verspätet aus seiner persistenten Session bekommt; Sessions nicht,
sie sind kein Befehl. MQTT v5, damit der Broker eine Ablehnung meldet (PUBACK 135) statt
die Nachricht still zu verwerfen.

Ein Publish gilt als gesendet, wenn das PUBACK einen Reason Code unter 128 trägt, auch
16 „No matching subscribers“ (D-1). Ob ein Pico den Befehl bekommt, zeigt erst sein Ack.
"""

import logging
import threading
from dataclasses import dataclass
from typing import Any

import paho.mqtt.client as mqtt
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties
from paho.mqtt.reasoncodes import ReasonCode
from pydantic import BaseModel

from pipeline.common.config.mqtt import MqttSettings
from pipeline.common.config.network import NetworkSettings
from pipeline.common.config.pipeline import (
    CMD_MQTT_KEEPALIVE_S,
    CMD_PUBLISH_TIMEOUT_S,
    MQTT_RECONNECT_MAX_S,
    MQTT_RECONNECT_MIN_S,
)
from pipeline.control.commands import SESSION_TOPIC, cmd_topic, encode

log = logging.getLogger(__name__)

# MQTT v5: Reason Codes ab 0x80 sind Fehler.
FAILURE_FROM = 0x80


@dataclass(frozen=True, slots=True)
class PublishResult:
    ok: bool
    reason: str


class CommandPublisher:
    """paho-Client mit eigenem Netzwerkthread; verbindet neu, solange er läuft."""

    def __init__(
        self,
        network: NetworkSettings,
        client_id: str,
        *,
        expiry_s: int,
        credentials: MqttSettings | None = None,
        timeout_s: float = CMD_PUBLISH_TIMEOUT_S,
        client: mqtt.Client | None = None,
    ) -> None:
        self._network = network
        self._credentials = credentials
        self._expiry_s = expiry_s
        self._timeout_s = timeout_s

        # Ergebnisse der PUBACKs je mid. Nie halten, während paho.publish läuft: paho
        # ruft on_publish unter seiner eigenen Sperre auf, die publish() auch braucht.
        self._cond = threading.Condition()
        self._acks: dict[int, ReasonCode] = {}
        self._abandoned: set[int] = set()
        self._connected = threading.Event()

        self._client = (
            client
            if client is not None
            else mqtt.Client(
                mqtt.CallbackAPIVersion.VERSION2,
                client_id=client_id,
                protocol=mqtt.MQTTv5,
            )
        )
        self._client.enable_logger()
        self._client.reconnect_delay_set(MQTT_RECONNECT_MIN_S, MQTT_RECONNECT_MAX_S)
        self._client.on_connect = self._on_connect
        self._client.on_connect_fail = self._on_connect_fail
        self._client.on_disconnect = self._on_disconnect
        self._client.on_publish = self._on_publish

    # Steuerung -------------------------------------------------------------------------

    def start(self) -> None:
        """Verbinden (asynchron, paho wiederholt selbst) und Netzwerkthread starten."""
        creds = self._credentials
        if creds is not None and creds.username and creds.password is not None:
            self._client.username_pw_set(
                creds.username, creds.password.get_secret_value()
            )
        self._client.connect_async(
            self._network.mqtt_host,
            self._network.mqtt_port,
            keepalive=CMD_MQTT_KEEPALIVE_S,
            clean_start=True,
        )
        self._client.loop_start()

    def stop(self) -> None:
        self._client.disconnect()
        self._client.loop_stop()

    @property
    def connected(self) -> bool:
        return self._connected.is_set()

    def wait_connected(self, timeout_s: float) -> bool:
        return self._connected.wait(timeout_s)

    # Senden ----------------------------------------------------------------------------

    def send_cmd(self, target: str, message: BaseModel) -> PublishResult:
        """Befehl an ``thesis/<target>/cmd`` mit Message Expiry."""
        props = Properties(PacketTypes.PUBLISH)
        props.MessageExpiryInterval = self._expiry_s
        return self._publish(cmd_topic(target), encode(message), props)

    def send_session(self, message: BaseModel) -> PublishResult:
        """Session an ``thesis/laptop/session``, ohne Message Expiry (H)."""
        return self._publish(SESSION_TOPIC, encode(message), None)

    def _publish(
        self, topic: str, payload: bytes, props: Properties | None
    ) -> PublishResult:
        if not self.connected:
            return PublishResult(ok=False, reason="keine Verbindung zum Broker")
        info = self._client.publish(topic, payload, qos=1, retain=False, properties=props)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            # paho behält die Nachricht und sendet sie nach dem Wiederverbinden; die
            # Message Expiry begrenzt, wie spät sie ankommt.
            return PublishResult(ok=False, reason=mqtt.error_string(info.rc))
        with self._cond:
            if not self._cond.wait_for(lambda: info.mid in self._acks, self._timeout_s):
                self._abandoned.add(info.mid)
                return PublishResult(ok=False, reason="kein PUBACK vom Broker")
            reason = self._acks.pop(info.mid)
        if reason.value >= FAILURE_FROM:
            return PublishResult(ok=False, reason=str(reason))
        return PublishResult(ok=True, reason=str(reason))

    # Callbacks (Netzwerkthread von paho) ------------------------------------------------

    def _on_connect(
        self,
        _client: mqtt.Client,
        _userdata: Any,
        _flags: mqtt.ConnectFlags,
        reason_code: ReasonCode,
        _properties: Properties | None,
    ) -> None:
        if reason_code.is_failure:
            log.warning(
                "Verbindungsversuch gescheitert", extra={"reason": str(reason_code)}
            )
            return
        self._connected.set()
        log.info("Mit dem Broker verbunden")

    def _on_connect_fail(self, _client: mqtt.Client, _userdata: Any) -> None:
        log.warning(
            "Verbindungsversuch gescheitert",
            extra={"mqtt": f"{self._network.mqtt_host}:{self._network.mqtt_port}"},
        )

    def _on_disconnect(
        self,
        _client: mqtt.Client,
        _userdata: Any,
        _flags: mqtt.DisconnectFlags,
        reason_code: ReasonCode,
        _properties: Properties | None,
    ) -> None:
        was_connected = self._connected.is_set()
        self._connected.clear()
        if was_connected:
            log.warning("Verbindung getrennt", extra={"reason": str(reason_code)})

    def _on_publish(
        self,
        _client: mqtt.Client,
        _userdata: Any,
        mid: int,
        reason_code: ReasonCode,
        _properties: Properties | None,
    ) -> None:
        with self._cond:
            if mid in self._abandoned:
                # Zu spät; paho vergibt die mid danach neu.
                self._abandoned.discard(mid)
                return
            self._acks[mid] = reason_code
            self._cond.notify_all()
