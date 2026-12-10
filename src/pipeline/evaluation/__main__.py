"""Aufruf: ``python -m pipeline.evaluation serve`` (Dienst ``evaluator``) bzw. ``once``
(ein Durchlauf, dann Ende; ``tools/dev.py evaluate``). Siehe docs/adr/0013-abgleich-mqtt-sd.md."""

import logging
import sys
from pathlib import Path
from typing import Annotated

import psycopg
import typer

from pipeline.common.config import ConfigError, load
from pipeline.common.config.db import RawDbSettings, ResultsDbSettings, Target
from pipeline.common.config.network import NetworkSettings
from pipeline.common.config.pipeline import (
    DB_CONNECT_OPTIONS,
    EVAL_EXPORT_DIR,
    EVAL_INTERVAL_S,
)
from pipeline.common.db import DbOutage, connect
from pipeline.common.lifecycle import install_stop_handlers
from pipeline.common.log import setup_logging
from pipeline.common.metrics import start_metrics_server
from pipeline.common.version import pipeline_version
from pipeline.evaluation.analyses.source_comparison import ANALYSIS_VERSION
from pipeline.evaluation.service import EvaluatorService

log = logging.getLogger("pipeline.evaluation")

app = typer.Typer(add_completion=False, no_args_is_help=False)

ExportDir = Annotated[
    Path, typer.Option("--export-dir", help="Ordner für Parquet-Ausgaben (data/exports)")
]
Interval = Annotated[float, typer.Option("--interval-s", help="Abstand der Durchläufe")]


def _service(export_dir: Path, interval_s: float, *, metrics: bool) -> EvaluatorService:
    setup_logging()
    try:
        network = load(NetworkSettings)
        raw_db = load(RawDbSettings)
        results_db = load(ResultsDbSettings)
    except ConfigError as exc:
        log.critical("Ungültige Konfiguration", exc_info=True)
        raise typer.Exit(code=1) from exc
    version = pipeline_version()
    log.info(
        "Dienst gestartet",
        extra={
            "version": version,
            "analysis_version": ANALYSIS_VERSION,
            "raw_db": f"{network.raw_db_host}:{network.raw_db_port}/{raw_db.name}",
            "results_db": f"{network.results_db_host}:{network.results_db_port}/{results_db.name}",
            "db_user": raw_db.user,
            "export_dir": str(export_dir),
            "interval_s": interval_s,
        },
    )
    stop = install_stop_handlers()
    if metrics:
        start_metrics_server(network.metrics_port)

    def connect_raw() -> psycopg.Connection:
        return connect(
            network,
            raw_db,
            autocommit=True,
            application_name="evaluator",
            **DB_CONNECT_OPTIONS,
        )

    def connect_results() -> psycopg.Connection:
        return connect(
            network,
            results_db,
            autocommit=True,
            application_name="evaluator",
            **DB_CONNECT_OPTIONS,
        )

    return EvaluatorService(
        connect_raw,
        connect_results,
        stop=stop,
        export_root=export_dir,
        pipeline_version=version,
        raw_outage=DbOutage(log, Target.RAW),
        results_outage=DbOutage(log, Target.RESULTS),
        interval_s=interval_s,
    )


@app.command()
def serve(
    export_dir: ExportDir = Path(EVAL_EXPORT_DIR),
    interval_s: Interval = EVAL_INTERVAL_S,
) -> None:
    """Dienst: ein Durchlauf beim Start, danach alle ``interval_s`` Sekunden."""
    code = _service(export_dir, interval_s, metrics=True).run()
    raise typer.Exit(code=code)


@app.command()
def once(export_dir: ExportDir = Path(EVAL_EXPORT_DIR)) -> None:
    """Ein Durchlauf, dann Ende. Exit 1, wenn er oder ein Boot scheiterte."""
    outcome = _service(export_dir, EVAL_INTERVAL_S, metrics=False).cycle()
    raise typer.Exit(code=0 if outcome is not None and outcome.failed == 0 else 1)


def main() -> None:
    # Ohne Unterbefehl wie serve (Standard des Dienstes).
    if len(sys.argv) == 1:
        sys.argv.append("serve")
    app()


if __name__ == "__main__":
    main()
