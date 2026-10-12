"""Metriken des processor (plan-processor.md 8.1): Verzugs-Gauges und Zähler."""

from datetime import UTC, datetime, timedelta

from prometheus_client import REGISTRY

from pipeline.processing import metrics
from pipeline.processing.rows import Outcome, RawRow, Source


def _raw(raw_id: int, source: Source = "mqtt", age_s: float = 10) -> RawRow:
    return RawRow(raw_id, datetime.now(UTC) - timedelta(seconds=age_s), source, "{}")


def test_backlog_aus_dem_aggregat_und_im_durchlauf():
    backlog = metrics.Backlog()
    old = datetime.now(UTC) - timedelta(minutes=5)
    backlog.set([("sd", 3, old)])
    assert (
        REGISTRY.get_sample_value(
            "pipeline_processing_backlog_messages", {"source": "sd"}
        )
        == 3
    )
    assert (
        REGISTRY.get_sample_value(
            "pipeline_processing_backlog_messages", {"source": "mqtt"}
        )
        == 0
    )
    age = REGISTRY.get_sample_value(
        "pipeline_processing_backlog_oldest_seconds", {"source": "sd"}
    )
    assert age is not None and 299 < age < 310
    backlog.processed([_raw(1, "sd", 60), _raw(2, "sd", 50)])
    assert backlog.count["sd"] == 1
    backlog.processed([_raw(3, "sd", 40)])
    assert backlog.count["sd"] == 0
    assert (
        REGISTRY.get_sample_value(
            "pipeline_processing_backlog_oldest_seconds", {"source": "sd"}
        )
        == 0
    )


def test_zaehler_je_ergebnis():
    labels = {"kind": "unknown", "source": "sd", "result": "error", "error_stage": "json"}
    before = REGISTRY.get_sample_value("pipeline_processing_messages_total", labels) or 0
    outcome = Outcome("ok", kind="zzz").failed("json", "json_invalid", "kaputt")
    metrics.count([(_raw(1, "sd"), outcome)], datetime.now(UTC))
    assert (
        REGISTRY.get_sample_value("pipeline_processing_messages_total", labels)
        == before + 1
    )
