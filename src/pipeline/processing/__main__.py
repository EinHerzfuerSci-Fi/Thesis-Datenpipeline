"""Aufruf: ``python -m pipeline.processing`` (Dienst ``processor`` in ``compose.yaml``)."""

import logging
import sys

import psycopg

from pipeline.common.config import ConfigError, load
from pipeline.common.config.db import RawDbSettings, Target
from pipeline.common.config.network import NetworkSettings
from pipeline.common.config.pipeline import (
    DB_CONNECT_OPTIONS,
    PROCESSING_MAX_BATCH,
    PROCESSING_POLL_S,
    PROCESSING_SWEEP_INTERVAL_S,
    PROCESSING_WINDOW_S,
)
from pipeline.common.db import DbOutage, connect
from pipeline.common.lifecycle import install_stop_handlers
from pipeline.common.log import setup_logging
from pipeline.common.metrics import start_metrics_server
from pipeline.common.version import pipeline_version
from pipeline.processing.service import ProcessorService

log = logging.getLogger("pipeline.processing")


def main() -> int:
    setup_logging()
    try:
        network = load(NetworkSettings)
        db = load(RawDbSettings)
    except ConfigError:
        log.critical("Ungültige Konfiguration", exc_info=True)
        return 1
    version = pipeline_version()
    log.info(
        "Dienst gestartet",
        extra={
            "version": version,
            "raw_db": f"{network.raw_db_host}:{network.raw_db_port}/{db.name}",
            "db_user": db.user,
            "metrics_port": network.metrics_port,
            "max_batch": PROCESSING_MAX_BATCH,
            "poll_s": PROCESSING_POLL_S,
            "window_s": PROCESSING_WINDOW_S,
            "sweep_interval_s": PROCESSING_SWEEP_INTERVAL_S,
        },
    )
    stop = install_stop_handlers()
    start_metrics_server(network.metrics_port)

    def connect_db() -> psycopg.Connection:
        return connect(
            network,
            db,
            autocommit=True,
            application_name="processor",
            **DB_CONNECT_OPTIONS,
        )

    service = ProcessorService(
        connect_db,
        stop=stop,
        version=version,
        outage=DbOutage(log, Target.RAW),
    )
    return service.run()


if __name__ == "__main__":
    sys.exit(main())
