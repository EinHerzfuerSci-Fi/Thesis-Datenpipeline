import logging

from prometheus_client import REGISTRY

from pipeline.common.config.db import Target
from pipeline.common.db import DbOutage
from pipeline.common.log import MetricsHandler


def sample(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


def test_log_meldungen_gezaehlt():
    logger = logging.getLogger("pipeline.test_metrics.log")
    handler = MetricsHandler()
    logger.addHandler(handler)
    logger.propagate = False
    before = sample("pipeline_log_messages_total", level="ERROR")
    try:
        logger.error("Test")
        logger.error("Test")
    finally:
        logger.removeHandler(handler)

    assert sample("pipeline_log_messages_total", level="ERROR") == before + 2


def test_db_outage_setzt_metriken():
    logger = logging.getLogger("pipeline.test_metrics.db")
    logger.disabled = True
    outage = DbOutage(logger, Target.RESULTS)
    before = sample("pipeline_db_outages_total", database="results")

    outage.recovered()
    assert sample("pipeline_db_connected", database="results") == 1

    outage.failed(ConnectionError("weg"))
    outage.failed(ConnectionError("weg"))
    assert sample("pipeline_db_connected", database="results") == 0
    assert sample("pipeline_db_outages_total", database="results") == before + 1

    outage.recovered()
    outage.failed(ConnectionError("wieder weg"))
    assert sample("pipeline_db_outages_total", database="results") == before + 2
