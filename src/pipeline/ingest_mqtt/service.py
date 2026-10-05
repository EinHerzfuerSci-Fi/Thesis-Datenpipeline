"""Start, Threads und geordnetes Beenden des Ingestors (plan-mqtt-ingest.md, 4.1, 4.4)."""

import logging
import queue
import threading
import time
from datetime import UTC, datetime
from uuid import UUID

import psycopg

from pipeline.common.config.db import RawDbSettings, Target
from pipeline.common.config.mqtt import MqttSettings
from pipeline.common.config.network import NetworkSettings
from pipeline.common.config.pipeline import (
    DB_CONNECT_OPTIONS,
    INGEST_DISCONNECT_WAIT_S,
    INGEST_STOP_TIMEOUT_S,
)
from pipeline.common.db import DbOutage, connect
from pipeline.common.lifecycle import install_stop_handlers
from pipeline.ingest_mqtt import metrics
from pipeline.ingest_mqtt.items import IngestEvent, QueueItem
from pipeline.ingest_mqtt.receiver import MqttReceiver
from pipeline.ingest_mqtt.writer import DeadlineReached, FatalIngestError, Writer

log = logging.getLogger(__name__)


def _now() -> datetime:
    return datetime.now(UTC)


class IngestService:
    def __init__(
        self,
        network: NetworkSettings,
        db: RawDbSettings,
        mqtt: MqttSettings,
        run_id: UUID,
    ) -> None:
        self._network = network
        self._db = db
        self._mqtt = mqtt
        self._run_id = run_id

    def _connect_db(self) -> psycopg.Connection:
        return connect(
            self._network,
            self._db,
            autocommit=True,
            application_name="ingest_mqtt",
            **DB_CONNECT_OPTIONS,
        )

    def run(self) -> int:
        """Bis SIGTERM/SIGINT laufen; liefert den Exit-Code."""
        stop = install_stop_handlers()
        items: queue.Queue[QueueItem] = queue.Queue()
        receiver = MqttReceiver(self._network, items, stop, credentials=self._mqtt)
        writer = Writer(
            items=items,
            ack=receiver.ack,
            connect=self._connect_db,
            run_id=self._run_id,
            stop=stop,
            outage=DbOutage(log, Target.RAW),
        )
        metrics.QUEUE.set_function(items.qsize)
        metrics.UNACKED_OLDEST.set_function(receiver.oldest_unacked_age)
        metrics.CONNECTED.set(0)

        # 1. DB verbinden und start schreiben; erst dann Nachrichten annehmen.
        try:
            writer.process([IngestEvent("start", _now())], ack=False)
        except DeadlineReached:
            log.info("Beendet, bevor die DB erreichbar war")
            return 0
        except FatalIngestError:
            return 1

        # 2. Broker und Writer-Thread
        receiver.start()
        thread = threading.Thread(target=writer.run, name="ingest-writer", daemon=True)
        thread.start()

        while not (
            stop.is_set() or receiver.taken_over.is_set() or writer.failed.is_set()
        ):
            stop.wait(0.5)
        exit_code = 1 if receiver.taken_over.is_set() or writer.failed.is_set() else 0
        stop.set()
        log.info("Dienst wird beendet", extra={"exit_code": exit_code})
        deadline = time.monotonic() + INGEST_STOP_TIMEOUT_S

        # 3. Laufenden Batch beenden lassen
        thread.join(timeout=max(0.0, deadline - time.monotonic()))
        if writer.failed.is_set() or thread.is_alive():
            if thread.is_alive():
                log.warning("Writer beim Beenden nicht fertig, nichts mehr bestätigt")
            receiver.disconnect(wait_s=INGEST_DISCONNECT_WAIT_S)
            receiver.loop_stop()
            return 1 if writer.failed.is_set() else exit_code

        # 4. Queue leeren und bestätigen, dann trennen, dann disconnected und stop
        #    schreiben: so steht disconnected immer vor stop (ingest_connections).
        writer.drain(ack=True)
        receiver.disconnect(wait_s=INGEST_DISCONNECT_WAIT_S)
        writer.drain(ack=False, extra=[IngestEvent("stop", _now())])
        receiver.loop_stop()
        writer.close()
        log.info("Dienst beendet", extra={"exit_code": exit_code})
        return exit_code
