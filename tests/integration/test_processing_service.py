"""Der Dienst ``processor`` (plan-processor.md 4, 6, 12.3; Schritt 7).

Meist in-process (``ProcessorService`` in einem Thread, kurze Intervalle), als Subprozess
für Start, Stopp und Sperre wie im Betrieb. Ende zu Ende: picosim → Mosquitto →
Ingestor → processor.
"""

import logging
import threading
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from containers import SUPERUSER, Broker, RawDb
from services import Service, wait_connected, wait_until

from picosim.scenarios import SCENARIOS
from picosim.scheduler import Pace
from picosim.world import MqttOptions, run_scenario
from pipeline.common.config.db import Target
from pipeline.common.db import DbOutage
from pipeline.common.raw_store import RawMessage, copy_raw_messages
from pipeline.processing import service as service_module
from pipeline.processing.batch import Halted
from pipeline.processing.rows import RawRow
from pipeline.processing.service import ProcessorService

pytestmark = pytest.mark.integration

DEV = "e6614103e7a1b2c3"
log = logging.getLogger(__name__)


@dataclass
class Running:
    service: ProcessorService
    stop: threading.Event
    thread: threading.Thread
    exit_code: list[int] = field(default_factory=list)

    def finish(self, timeout_s: float = 15) -> int:
        self.stop.set()
        self.thread.join(timeout_s)
        assert not self.thread.is_alive()
        return self.exit_code[0]


@pytest.fixture
def run_service(raw_db: RawDb) -> Iterator[Callable[..., Running]]:
    started: list[Running] = []

    def start(**options: object) -> Running:
        stop = threading.Event()
        defaults: dict[str, object] = {
            "poll_s": 0.1,
            "lock_retry_s": 0.2,
            "reconnect_min_s": 0.1,
            "reconnect_max_s": 0.5,
        }
        service = ProcessorService(
            lambda: raw_db.connect("processor", application_name="processor"),
            stop=stop,
            version="test",
            outage=DbOutage(log, Target.RAW),
            **(defaults | options),  # ty: ignore[invalid-argument-type]
        )
        running = Running(service, stop, threading.Thread(target=lambda: None))
        running.thread = threading.Thread(
            target=lambda: running.exit_code.append(service.run()), daemon=True
        )
        running.thread.start()
        started.append(running)
        return running

    yield start
    for running in started:
        running.stop.set()
        running.thread.join(15)


def data(n: int, *, start: int = 0, ts: datetime | None = None) -> list[RawMessage]:
    """``n`` Datensätze (data) einer Messreihe, wie der Ingestor sie anlandet."""
    received = ts or datetime.now(UTC)
    rows = []
    for seq in range(start, start + n):
        payload = (
            f'{{"v":2,"k":"data","dev":"{DEV}","fw":"0.3.0","boot":0,"run":0,'
            f'"seq":{seq},"up":{seq + 1}.0,"ts":null,'
            '"m":{"ds18b20":null,"dht22":null,"tcs3448":null}}'
        )
        rows.append(
            RawMessage(
                ts_received=received,
                source="mqtt",
                payload=payload,
                topic=f"thesis/{DEV}/data",
                device_id=DEV,
                mqtt_dup=False,
                mqtt_retained=False,
            )
        )
    return rows


def land(raw_db: RawDb, rows: list[RawMessage]) -> None:
    with raw_db.connect("ingestor") as conn, conn.transaction():
        copy_raw_messages(conn, rows)


def processed(raw_db: RawDb) -> int:
    return raw_db.scalar("SELECT count(*) FROM raw_processing")


def unprocessed(raw_db: RawDb) -> int:
    return raw_db.scalar("SELECT count(*) FROM processing_backlog")


def test_verarbeitet_und_wartet(raw_db, run_service):
    land(raw_db, data(30))
    running = run_service()
    wait_until(lambda: processed(raw_db) == 30, what="erste Nachrichten")
    land(raw_db, data(20, start=30))
    wait_until(lambda: processed(raw_db) == 50, what="weitere Nachrichten")
    assert raw_db.scalar("SELECT count(*) FROM measurements") == 50
    assert raw_db.scalar("SELECT count(*) FROM raw_processing WHERE result <> 'ok'") == 0
    assert running.finish() == 0


def test_volle_batches_ohne_pause(raw_db, run_service):
    land(raw_db, data(95))
    running = run_service(max_batch=10, poll_s=5.0)
    # Mit 5 s Pause zwischen nicht vollen Batches ginge das nicht in 3 s.
    wait_until(lambda: processed(raw_db) == 95, timeout_s=3, what="Rückstau")
    assert running.finish() == 0


def test_db_verbindung_weg(raw_db, run_service):
    land(raw_db, data(10))
    running = run_service()
    wait_until(lambda: processed(raw_db) == 10, what="vor dem Ausfall")
    with raw_db.connect(SUPERUSER) as conn:
        conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE application_name = 'processor'"
        )
    land(raw_db, data(10, start=10))
    wait_until(lambda: processed(raw_db) == 20, what="nach dem Ausfall")
    assert running.finish() == 0


def test_spaet_committete_zeilen(raw_db, run_service):
    """Im Fenster sofort, jenseits des Fensters im periodischen Durchlauf (4.3)."""
    running = run_service(window_s=600, sweep_interval_s=1.0)
    land(raw_db, data(5))
    wait_until(lambda: processed(raw_db) == 5, what="Normalbetrieb")
    # Wie ein SD-Import mit altem ts_received: 2 min (im Fenster) bzw. 1 h (außerhalb).
    land(raw_db, data(3, start=5, ts=datetime.now(UTC) - timedelta(minutes=2)))
    land(raw_db, data(3, start=8, ts=datetime.now(UTC) - timedelta(hours=1)))
    wait_until(lambda: processed(raw_db) == 11, what="spät committete Zeilen")
    assert running.finish() == 0


def test_zweite_instanz_wartet(raw_db, run_service):
    first = run_service()
    land(raw_db, data(5))
    wait_until(lambda: processed(raw_db) == 5, what="erste Instanz")
    second = run_service()
    land(raw_db, data(5, start=5))
    wait_until(lambda: processed(raw_db) == 10, what="erste Instanz weiter")
    assert first.finish() == 0
    land(raw_db, data(5, start=10))
    wait_until(lambda: processed(raw_db) == 15, what="zweite Instanz übernimmt")
    assert second.finish() == 0


def test_programmfehler_nach_versuchen_ende(raw_db, run_service, monkeypatch):
    def broken(*_args: object) -> None:
        raise psycopg.errors.UndefinedTable("weg")

    monkeypatch.setattr(service_module, "run_batch", broken)
    land(raw_db, data(3))
    running = run_service(fatal_pauses_s=(0.01, 0.01))
    running.thread.join(10)
    assert running.exit_code == [1]
    assert processed(raw_db) == 0


def test_angehalten_bis_zum_stopp(raw_db, run_service, monkeypatch):
    def halt(_store: object, raws: list[RawRow], _cache: object) -> None:
        raise Halted(raws[0], psycopg.errors.ForeignKeyViolation("weg"))

    monkeypatch.setattr(service_module, "run_batch", halt)
    land(raw_db, data(3))
    running = run_service()
    wait_until(lambda: running.service.halted, what="angehalten")
    assert running.thread.is_alive()
    assert running.finish() == 0


def test_subprozess_start_stopp_und_sperre(raw_db, start_processor):
    land(raw_db, data(10))
    first: Service = start_processor()
    wait_until(lambda: processed(raw_db) == 10, what="Subprozess verarbeitet")
    second: Service = start_processor()
    wait_until(
        lambda: any(e.get("msg", "").startswith("Sperre belegt") for e in second.logs()),
        what="zweite Instanz wartet",
    )
    assert first.stop() == 0
    land(raw_db, data(5, start=10))
    wait_until(lambda: processed(raw_db) == 15, what="zweite Instanz übernimmt")
    assert second.stop() == 0
    messages = [e.get("msg") for e in first.logs()]
    assert "Dienst gestartet" in messages
    assert "Dienst beendet" in messages


@pytest.mark.parametrize("name", ["happy_path", "session_three_picos", "reboot_mid_run"])
def test_ende_zu_ende(raw_db, broker: Broker, start_ingestor, start_processor, name):
    """picosim → Mosquitto → Ingestor → processor; alles ok, Messreihen wie im Manifest."""
    start_ingestor(broker)
    wait_connected(raw_db)
    processor = start_processor()
    manifest = run_scenario(
        SCENARIOS[name],
        seed=500,
        pace=Pace.FAST,
        speed=25.0,
        mqtt=MqttOptions(broker.host, broker.port, persistent_session=False),
    )
    wait_until(
        lambda: processed(raw_db) >= len(manifest.sent) and unprocessed(raw_db) == 0,
        timeout_s=30,
        what="alles verarbeitet",
    )
    assert raw_db.scalar("SELECT count(*) FROM raw_processing WHERE result <> 'ok'") == 0
    with raw_db.connect() as conn:
        rows = conn.execute(
            "SELECT device_id, run_id, effective_state FROM runs_current"
        ).fetchall()
    runs = {(dev, run): state for dev, run, state in rows}
    for dev, truth in manifest.devices.items():
        for run in truth.runs:
            expected = "finished" if run.end_reason else "aborted"
            assert runs[dev, run.run] == expected
    assert processor.stop() == 0


def test_metriken_im_endpunkt(raw_db, start_processor):
    """Subprozess: Zähler je Ergebnis, Batch-Metriken, Verzug 0, Neuaufbau erkannt und
    beendet (raw_processing war beim Start leer), nicht angehalten."""
    land(raw_db, data(12))
    processor: Service = start_processor()
    wait_until(lambda: processed(raw_db) == 12, what="verarbeitet")
    wait_until(
        lambda: (
            processor.metric("pipeline_processing_rebuild_active") == 0
            and any(e.get("msg") == "Neuaufbau verarbeitet" for e in processor.logs())
        ),
        what="Neuaufbau beendet",
    )
    assert processor.metric("pipeline_processing_messages_total") == 12
    assert processor.metric("pipeline_processing_batch_messages_count") >= 1
    assert processor.metric("pipeline_processing_batch_duration_seconds_count") >= 1
    assert processor.metric("pipeline_processing_lag_seconds_count") == 12
    assert processor.metric("pipeline_processing_backlog_messages") == 0
    assert processor.metric("pipeline_processing_halted") == 0
    messages = [e.get("msg") for e in processor.logs()]
    assert "Neuaufbau erkannt: raw_processing ist leer" in messages
    assert processor.stop() == 0
