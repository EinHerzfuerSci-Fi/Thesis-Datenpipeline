"""Aufruf: ``python -m pipeline.ingest_mqtt`` (Dienst ``ingestor`` in ``compose.yaml``)."""

import logging
import sys
from uuid import uuid4

from pipeline.common.config import ConfigError, load
from pipeline.common.config.db import RawDbSettings
from pipeline.common.config.mqtt import MqttSettings
from pipeline.common.config.network import NetworkSettings
from pipeline.common.config.pipeline import MQTT_CLIENT_ID
from pipeline.common.log import bind_process_context, setup_logging
from pipeline.common.metrics import start_metrics_server
from pipeline.common.version import pipeline_version
from pipeline.ingest_mqtt.service import IngestService

log = logging.getLogger("pipeline.ingest_mqtt")


def main() -> int:
    setup_logging()
    run_id = uuid4()
    # Kennung des Prozesslaufs in jeder Log-Zeile und in ingest_events (ADR 0004, G2).
    bind_process_context(ingest_run_id=str(run_id))
    try:
        network = load(NetworkSettings)
        db = load(RawDbSettings)
        mqtt = load(MqttSettings)
    except ConfigError:
        log.critical("Ungültige Konfiguration", exc_info=True)
        return 1
    log.info(
        "Dienst gestartet",
        extra={
            "version": pipeline_version(),
            "mqtt": f"{network.mqtt_host}:{network.mqtt_port}",
            "client_id": MQTT_CLIENT_ID,
            "mqtt_auth": mqtt.auth,
            "mqtt_user": mqtt.username,
            "raw_db": f"{network.raw_db_host}:{network.raw_db_port}/{db.name}",
            "db_user": db.user,
            "metrics_port": network.metrics_port,
        },
    )
    if mqtt.auth == "off":
        log.warning(
            "Broker ohne Anmeldung (MQTT_AUTH=off): jedes Gerät im Netz darf alles, "
            "nur für Entwicklung"
        )
    start_metrics_server(network.metrics_port)
    return IngestService(network, db, mqtt, run_id).run()


if __name__ == "__main__":
    sys.exit(main())
