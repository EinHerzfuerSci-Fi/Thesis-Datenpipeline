"""Writer mit nachgebildeter DB: Transaktionen, Savepoints, Fehler auf Bestellung."""

import base64
import logging
import queue
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from uuid import uuid4

import psycopg
import pytest
from ingest_helpers import DEV, received

from pipeline.common.config.db import Target
from pipeline.common.db import DbOutage
from pipeline.common.raw_store import FALLBACK_PREFIX, RawMessage
from pipeline.ingest_mqtt import writer as writer_module
from pipeline.ingest_mqtt.items import IngestEvent, QueueItem, Received
from pipeline.ingest_mqtt.writer import DeadlineReached, FatalIngestError, Writer

EVENT_TS = datetime(2026, 10, 5, 11, 59, tzinfo=UTC)


@dataclass
class FakeDb:
    rows: list[RawMessage] = field(default_factory=list)
    events: list[IngestEvent] = field(default_factory=list)
    reject_payloads: set[str] = field(default_factory=set)
    reject_topics: set[str] = field(default_factory=set)
    transient_failures: int = 0
    programming_failures: int = 0
    fail_events: bool = False
    connects: int = 0
    down: bool = False


class FakeConn:
    """Verhält sich bei Transaktionen wie psycopg: Was in einem gescheiterten Block
    geschrieben wurde, ist weg; der Fehler geht weiter."""

    def __init__(self, db: FakeDb) -> None:
        self.db = db
        self.closed = False

    @contextmanager
    def transaction(self) -> Iterator[None]:
        rows, events = len(self.db.rows), len(self.db.events)
        try:
            yield
        except BaseException:
            del self.db.rows[rows:]
            del self.db.events[events:]
            raise

    def close(self) -> None:
        self.closed = True


def fake_copy(conn: FakeConn, rows: Sequence[RawMessage]) -> int:
    db = conn.db
    if db.transient_failures:
        db.transient_failures -= 1
        raise psycopg.OperationalError
    if db.programming_failures:
        db.programming_failures -= 1
        raise psycopg.errors.UndefinedColumn
    for row in rows:
        if row.payload in db.reject_payloads or row.topic in db.reject_topics:
            raise psycopg.errors.CheckViolation("abgelehnt")
    db.rows.extend(rows)
    return len(rows)


def fake_insert_events(conn: FakeConn, _run_id, events: Sequence[IngestEvent]) -> None:
    if conn.db.fail_events:
        raise psycopg.errors.CheckViolation
    conn.db.events.extend(events)


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch) -> FakeDb:
    monkeypatch.setattr(writer_module, "copy_raw_messages", fake_copy)
    monkeypatch.setattr(writer_module, "insert_events", fake_insert_events)
    return FakeDb()


@dataclass
class Harness:
    writer: Writer
    db: FakeDb
    acked: list[int]
    items: queue.Queue[QueueItem]
    stop: threading.Event


@pytest.fixture
def harness(db: FakeDb) -> Harness:
    acked: list[int] = []

    def ack(batch: Sequence[Received]) -> int:
        acked.extend(r.mid for r in batch)
        return len(batch)

    def connect() -> FakeConn:
        if db.down:
            raise psycopg.OperationalError
        db.connects += 1
        return FakeConn(db)

    items: queue.Queue[QueueItem] = queue.Queue()
    stop = threading.Event()
    logger = logging.getLogger("pipeline.test_ingest_writer")
    writer = Writer(
        items=items,
        ack=ack,
        connect=connect,  # ty: ignore[invalid-argument-type]
        run_id=uuid4(),
        stop=stop,
        outage=DbOutage(logger, Target.RAW),
        max_delay_s=0.01,
        stop_timeout_s=0.3,
        fatal_pauses_s=(0.0, 0.0),
        reconnect_min_s=0.01,
        reconnect_max_s=0.02,
    )
    return Harness(writer, db, acked, items, stop)


def batch(*mids: int) -> list[Received]:
    return [received(f'{{"n":{mid}}}'.encode(), mid=mid) for mid in mids]


def test_schreiben_dann_bestaetigen(harness: Harness):
    harness.writer.process(batch(1, 2, 3), ack=True)
    assert [r.payload for r in harness.db.rows] == ['{"n":1}', '{"n":2}', '{"n":3}']
    assert harness.acked == [1, 2, 3]


def test_ohne_ack_beim_beenden(harness: Harness):
    harness.writer.process(batch(1), ack=False)
    assert len(harness.db.rows) == 1
    assert harness.acked == []


def test_db_weg_denselben_batch_wiederholen(harness: Harness):
    harness.db.transient_failures = 2
    harness.writer.process(batch(1, 2), ack=True)
    assert len(harness.db.rows) == 2
    assert harness.acked == [1, 2]
    # Nach jedem Verbindungsfehler wird neu verbunden.
    assert harness.db.connects == 3


def test_programmfehler_nach_versuchen_ende_ohne_ack(harness: Harness):
    harness.db.programming_failures = 10
    with pytest.raises(FatalIngestError):
        harness.writer.process(batch(1), ack=True)
    assert harness.db.rows == []
    assert harness.acked == []


def test_programmfehler_voruebergehend(harness: Harness):
    harness.db.programming_failures = 2
    harness.writer.process(batch(1), ack=True)
    assert harness.acked == [1]


def test_abgelehnte_zeile_wird_ersatzzeile(harness: Harness):
    harness.db.reject_payloads = {'{"n":3}'}
    harness.writer.process(batch(1, 2, 3, 4, 5), ack=True)
    rows = harness.db.rows
    # Reihenfolge bleibt, nur die abgelehnte Zeile ist ersetzt.
    assert [r.payload for r in rows[:2] + rows[3:]] == [
        '{"n":1}',
        '{"n":2}',
        '{"n":4}',
        '{"n":5}',
    ]
    assert base64.b64decode(rows[2].payload) == b'{"n":3}'
    assert rows[2].decode_note is not None
    assert rows[2].decode_note.startswith(FALLBACK_PREFIX)
    assert rows[2].device_id is None
    assert harness.acked == [1, 2, 3, 4, 5]


def test_ersatzzeile_abgelehnt_ende_ohne_ack(harness: Harness):
    topic = f"thesis/{DEV}/kaputt"
    harness.db.reject_topics = {topic}
    with pytest.raises(FatalIngestError):
        harness.writer.process([received(topic=topic, mid=7)], ack=True)
    assert harness.acked == []


def test_ereignis_blockiert_nachrichten_nicht(harness: Harness):
    harness.db.fail_events = True
    harness.writer.process([IngestEvent("connected", EVENT_TS), *batch(1)], ack=True)
    assert harness.db.events == []
    assert len(harness.db.rows) == 1
    assert harness.acked == [1]


def test_ereignisse_ueberstehen_db_ausfall(harness: Harness):
    harness.db.transient_failures = 1
    event = IngestEvent("disconnected", EVENT_TS, "Unspecified error")
    harness.writer.process([event, *batch(1)], ack=True)
    assert harness.db.events == [event]


def test_frist_beim_beenden(harness: Harness):
    harness.db.down = True
    harness.stop.set()
    with pytest.raises(DeadlineReached):
        harness.writer.process(batch(1), ack=True)
    assert harness.acked == []


def test_drain_schreibt_rest_und_zuletzt_stop(harness: Harness):
    for item in batch(1, 2):
        harness.items.put(item)
    harness.items.put(IngestEvent("disconnected", EVENT_TS))
    stop_event = IngestEvent("stop", EVENT_TS)
    assert harness.writer.drain(ack=False, extra=[stop_event])
    assert [e.event for e in harness.db.events] == ["disconnected", "stop"]
    assert len(harness.db.rows) == 2
    assert harness.acked == []


def test_run_schleife(harness: Harness):
    thread = threading.Thread(target=harness.writer.run)
    thread.start()
    for item in batch(1, 2, 3):
        harness.items.put(item)
    deadline = threading.Event()
    for _ in range(100):
        if harness.acked == [1, 2, 3]:
            break
        deadline.wait(0.02)
    harness.stop.set()
    thread.join(timeout=2)
    assert not thread.is_alive()
    assert harness.acked == [1, 2, 3]
    assert not harness.writer.failed.is_set()
