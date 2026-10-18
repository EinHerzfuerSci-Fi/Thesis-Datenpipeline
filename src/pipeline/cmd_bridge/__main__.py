"""Aufruf: ``python -m pipeline.cmd_bridge`` (Dienst ``cmd-bridge`` in ``compose.yaml``)."""

import logging
import sys

import uvicorn

from pipeline.cmd_bridge import metrics
from pipeline.cmd_bridge.app import create_app
from pipeline.cmd_bridge.runs import RunLookup
from pipeline.cmd_bridge.service import CommandBridge
from pipeline.common.config import ConfigError, load
from pipeline.common.config.control import CmdBridgeSettings, ControlSettings
from pipeline.common.config.db import RawDbSettings
from pipeline.common.config.mqtt import MqttSettings
from pipeline.common.config.network import NetworkSettings
from pipeline.common.config.pipeline import CMD_BRIDGE_MQTT_CLIENT_ID
from pipeline.common.lifecycle import install_stop_handlers
from pipeline.common.log import setup_logging
from pipeline.common.metrics import start_metrics_server
from pipeline.common.version import pipeline_version
from pipeline.control.publisher import CommandPublisher

log = logging.getLogger("pipeline.cmd_bridge")

# Im Container auf allen Schnittstellen; erreichbar ist der Port nur im Compose-Netz,
# compose.yaml gibt ihn nicht auf den Host frei (ADR 0011, E).
LISTEN_HOST = "0.0.0.0"  # noqa: S104


def main() -> int:
    setup_logging()
    try:
        network = load(NetworkSettings)
        db = load(RawDbSettings)
        mqtt = load(MqttSettings)
        control = load(ControlSettings)
        bridge_settings = load(CmdBridgeSettings)
    except ConfigError:
        log.critical("Ungültige Konfiguration", exc_info=True)
        return 1
    log.info(
        "Dienst gestartet",
        extra={
            "version": pipeline_version(),
            "mqtt": f"{network.mqtt_host}:{network.mqtt_port}",
            "client_id": CMD_BRIDGE_MQTT_CLIENT_ID,
            "mqtt_auth": mqtt.auth,
            "mqtt_user": mqtt.username,
            "raw_db": f"{network.raw_db_host}:{network.raw_db_port}/{db.name}",
            "db_user": db.user,
            "http_port": network.cmd_bridge_port,
            "metrics_port": network.metrics_port,
            "cmd_expiry_s": control.expiry_s,
        },
    )
    if mqtt.auth == "off":
        log.warning(
            "Broker ohne Anmeldung (MQTT_AUTH=off): jedes Gerät im Netz darf alles, "
            "nur für Entwicklung"
        )
    start_metrics_server(network.metrics_port)

    publisher = CommandPublisher(
        network,
        CMD_BRIDGE_MQTT_CLIENT_ID,
        expiry_s=control.expiry_s,
        credentials=mqtt,
    )
    metrics.CONNECTED.set_function(lambda: float(publisher.connected))
    bridge = CommandBridge(
        bridge_settings.token.get_secret_value(), publisher, RunLookup(network, db)
    )
    app = create_app(bridge, on_startup=publisher.start, on_shutdown=publisher.stop)
    # uvicorn fängt SIGTERM/SIGINT selbst, beendet laufende Anfragen, ruft on_shutdown
    # und löst das Signal danach erneut aus, mit den vorher gesetzten Handlern. Ohne
    # eigene Handler endete der Prozess dann mit -15 statt 0 wie die übrigen Dienste.
    install_stop_handlers()
    # log_config=None: keine eigenen Handler, die Meldungen gehen durch setup_logging();
    # Zugriffslog aus, jede Anfrage loggt die Bridge selbst.
    uvicorn.run(
        app,
        host=LISTEN_HOST,
        port=network.cmd_bridge_port,
        log_config=None,
        access_log=False,
    )
    log.info("Dienst beendet")
    return 0


if __name__ == "__main__":
    sys.exit(main())
