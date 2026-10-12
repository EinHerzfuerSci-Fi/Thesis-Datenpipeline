"""SD-Abschluss (plan-processor.md 7; Schritt 8) mit selbst angelegten Importen: Die
SD-Ausgabe von picosim wartet auf die Firmware (P16), die Zeilen stammen deshalb aus den
erzeugten Nachrichten eines Szenarios."""

import hashlib
import json
import logging
import threading
from datetime import UTC, datetime, timedelta

import pytest
from containers import RawDb

from picosim.scenarios import SCENARIOS
from picosim.world import run_scenario
from pipeline.common.config.db import Target
from pipeline.common.db import DbOutage
from pipeline.common.raw_store import RawMessage, copy_raw_messages
from pipeline.processing.batch import DbStore, run_batch
from pipeline.processing.imports import ImportCloser
from pipeline.processing.rows import RawRow
from pipeline.processing.service import ProcessorService
from pipeline.processing.state import Cache

pytestmark = pytest.mark.integration

START = 1_790_812_800.0
IMPORTED = datetime(2026, 10, 2, 9, 0, tzinfo=UTC)
SELECT_NEW = (
    "SELECT id, ts_received, source, payload, topic, device_id, import_id, line_no,"
    " mqtt_dup, mqtt_retained, decode_note FROM raw_messages WHERE id > %s ORDER BY id"
)


def pico_lines(name: str = "happy_path") -> list[str]:
    """Erzeugte Pico-Nachrichten eines Szenarios, wie sie auf der SD-Karte stünden."""
    manifest = run_scenario(SCENARIOS[name], seed=0, start=START)
    return [s.payload.decode() for s in manifest.generated if s.sender != "laptop"]


def land_file(raw_db: RawDb, lines: list[str], imported_at: datetime = IMPORTED) -> int:
    """Wie der SD-Importer: imports-Zeile (landed) und alle Zeilen in einer Transaktion,
    ``ts_received`` = ``imported_at`` (Vorgabe aus P10)."""
    digest = hashlib.sha256("\n".join(lines).encode() + imported_at.isoformat().encode())
    with raw_db.connect("ingestor") as conn, conn.transaction():
        row = conn.execute(
            "INSERT INTO imports (file_hash, file_name, archive_path, imported_at, status,"
            " lines_total) VALUES (%s, %s, %s, %s, 'landed', %s) RETURNING import_id",
            (
                digest.hexdigest(),
                "pico.jsonl",
                "archive/pico.jsonl",
                imported_at,
                len(lines),
            ),
        ).fetchone()
        assert row is not None
        import_id = row[0]
        copy_raw_messages(
            conn,
            [
                RawMessage(
                    ts_received=imported_at,
                    source="sd",
                    payload=line,
                    import_id=import_id,
                    line_no=i,
                )
                for i, line in enumerate(lines, start=1)
            ],
        )
    return import_id


def land_mqtt(raw_db: RawDb, lines: list[str], ts: datetime) -> None:
    rows = []
    for line in lines:
        m = json.loads(line)
        topic = f"thesis/{m['dev']}/{'cmd/ack' if m['k'] == 'ack' else m['k']}"
        rows.append(RawMessage(ts, "mqtt", line, topic=topic, device_id=m["dev"]))
    with raw_db.connect("ingestor") as conn, conn.transaction():
        copy_raw_messages(conn, rows)


def process(raw_db: RawDb, cache: Cache | None = None) -> None:
    """Alles Unverarbeitete in Batches verarbeiten (wie die Abholung, ohne Dienst)."""
    cache = cache or Cache()
    with raw_db.connect() as conn:
        raws = [RawRow(*r) for r in conn.execute(SELECT_NEW, (0,)).fetchall()]
    with raw_db.connect("processor") as conn:
        done = {row[0] for row in conn.execute("SELECT raw_id FROM raw_processing")}
        todo = sorted(
            (r for r in raws if r.id not in done), key=lambda r: (r.ts_received, r.id)
        )
        store = DbStore(conn, "test")
        for start in range(0, len(todo), 100):
            run_batch(store, todo[start : start + 100], cache)


def close(raw_db: RawDb, closer: ImportCloser | None = None):
    with raw_db.connect("processor") as conn:
        return (closer or ImportCloser()).run(conn)


def status(raw_db: RawDb, import_id: int) -> str:
    return raw_db.scalar("SELECT status FROM imports WHERE import_id = %s", (import_id,))


def test_vollstaendige_datei(raw_db):
    import_id = land_file(raw_db, pico_lines())
    process(raw_db)
    (done,) = close(raw_db)
    assert (done.import_id, done.status, done.runs) == (import_id, "complete", 1)
    with raw_db.connect() as conn:
        assert conn.execute("SELECT sd_imported_at FROM runs").fetchone() == (IMPORTED,)
        events = conn.execute(
            "SELECT trigger, source, old_state, new_state, ts FROM run_events ORDER BY id"
        ).fetchall()
    assert events[-1] == ("sd_import", "sd", "finished", "finished", IMPORTED)
    # Ein zweiter Lauf findet nichts mehr.
    assert close(raw_db) == []


def test_ohne_ende_unvollstaendig(raw_db):
    lines = [line for line in pico_lines() if json.loads(line).get("ev") != "end"]
    import_id = land_file(raw_db, lines)
    process(raw_db)
    close(raw_db)
    assert status(raw_db, import_id) == "incomplete"


def test_abgeschnittene_letzte_zeile(raw_db):
    lines = pico_lines()
    lines.append(lines[-1][: len(lines[-1]) // 2])
    import_id = land_file(raw_db, lines)
    process(raw_db)
    close(raw_db)
    assert status(raw_db, import_id) == "incomplete"


def test_datei_ohne_messreihe(raw_db):
    lines = [line for line in pico_lines() if json.loads(line)["k"] in {"info", "tele"}]
    lines = [line for line in lines if json.loads(line).get("run") is None]
    import_id = land_file(raw_db, lines)
    process(raw_db)
    (done,) = close(raw_db)
    assert (done.import_id, done.status, done.runs) == (import_id, "complete", 0)


def test_leere_datei(raw_db):
    import_id = land_file(raw_db, [])
    (done,) = close(raw_db)
    assert (done.import_id, done.status) == (import_id, "complete")


def test_unverarbeitete_zeilen_warten(raw_db):
    land_file(raw_db, pico_lines())
    assert close(raw_db) == []


def test_zweite_kopie_derselben_karte(raw_db):
    """Zweiter Import (spätere, gleiche Kopie): Zeilen sind duplicate der ersten SD-Kopie,
    das Ende steht trotzdem in der Datei; sd_imported_at wird überschrieben (O4)."""
    lines = pico_lines()
    first = land_file(raw_db, lines)
    process(raw_db)
    close(raw_db)
    later = IMPORTED + timedelta(days=1)
    second = land_file(raw_db, lines, later)
    process(raw_db)
    (done,) = close(raw_db)
    assert (done.import_id, done.status) == (second, "complete")
    assert status(raw_db, first) == "complete"
    with raw_db.connect() as conn:
        results = dict(
            conn.execute(
                "SELECT p.result, count(*) FROM raw_messages m JOIN raw_processing p"
                " ON p.raw_id = m.id AND p.ts_received = m.ts_received"
                " WHERE m.import_id = %s GROUP BY p.result",
                (second,),
            ).fetchall()
        )
        assert conn.execute("SELECT sd_imported_at FROM runs").fetchone() == (later,)
        assert conn.execute(
            "SELECT count(*) FROM run_events WHERE trigger = 'sd_import'"
        ).fetchone() == (2,)
    assert set(results) == {"duplicate"}


def test_start_nur_auf_der_karte(raw_db):
    """MQTT ohne Start (verloren), SD mit allem: Der Start von der Karte füllt den
    Platzhalter (finished → finished), das SD-Ende ist superseded, die Datei complete."""
    lines = pico_lines()
    mqtt = [line for line in lines if json.loads(line).get("ev") != "start"]
    land_mqtt(raw_db, mqtt, IMPORTED - timedelta(hours=1))
    process(raw_db)
    import_id = land_file(raw_db, lines)
    process(raw_db)
    (done,) = close(raw_db)
    assert (done.import_id, done.status) == (import_id, "complete")
    with raw_db.connect() as conn:
        runs = conn.execute("SELECT is_placeholder, state FROM runs").fetchall()
        starts = conn.execute(
            "SELECT old_state, new_state, source FROM run_events WHERE trigger = 'run_start'"
        ).fetchall()
    assert runs == [(False, "finished")]
    assert starts == [("finished", "finished", "sd")]


def test_dienst_schliesst_importe_ab(raw_db):
    """Der Dienst ruft den Abschluss nach jeder nicht vollen Runde auf."""
    import_id = land_file(raw_db, pico_lines())
    stop = threading.Event()
    service = ProcessorService(
        lambda: raw_db.connect("processor"),
        stop=stop,
        version="test",
        outage=DbOutage(logging.getLogger(__name__), Target.RAW),
        poll_s=0.1,
    )
    thread = threading.Thread(target=service.run, daemon=True)
    thread.start()
    try:
        deadline = datetime.now(UTC) + timedelta(seconds=20)
        while status(raw_db, import_id) == "landed" and datetime.now(UTC) < deadline:
            stop.wait(0.1)
    finally:
        stop.set()
        thread.join(15)
    assert status(raw_db, import_id) == "complete"
