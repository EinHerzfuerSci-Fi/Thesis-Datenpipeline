"""Batch gegen die echte Rohdaten-DB als Rolle ``processor`` (plan-processor.md 12.3):
Ergebnisse wie im Manifest, auch die Stufe ``db``; Kopien über die Suche in
``raw_processing``; Cache aus der DB nach einem Neustart; Anhalten bei einem
Trigger-Fehler."""

from datetime import UTC, datetime, timedelta

import pytest

from picosim.manifest import Manifest
from picosim.scenarios import SCENARIOS
from picosim.world import run_scenario
from pipeline.common.decode import decode_payload
from pipeline.common.raw_store import RawMessage, copy_raw_messages
from pipeline.common.topics import classify
from pipeline.processing.batch import DbStore, Halted, run_batch
from pipeline.processing.rows import RawRow
from pipeline.processing.state import Cache

pytestmark = pytest.mark.integration

START = 1_790_812_800.0
SELECT_RAW = (
    "SELECT id, ts_received, source, payload, topic, device_id, import_id, line_no,"
    " mqtt_dup, mqtt_retained, decode_note FROM raw_messages WHERE id > %s ORDER BY id"
)


def land(raw_db, manifest: Manifest, after_id: int = 0) -> list[RawRow]:
    """Alle gesendeten Nachrichten wie der Ingestor anlanden; die neuen Zeilen (``id`` >
    ``after_id``) als ``RawRow`` zurück, in der Reihenfolge von ``manifest.sent``."""
    messages = []
    for s in manifest.sent:
        decoded = decode_payload(s.payload)
        messages.append(
            RawMessage(
                ts_received=datetime.fromtimestamp(s.t, UTC) + timedelta(milliseconds=50),
                source="mqtt",
                payload=decoded.text,
                topic=s.topic,
                device_id=classify(s.topic).sender_device_id,
                mqtt_dup=False,
                mqtt_retained=s.retain,
                decode_note=decoded.note,
            )
        )
    with raw_db.connect("ingestor") as conn, conn.transaction():
        copy_raw_messages(conn, messages)
    with raw_db.connect() as conn:
        return [RawRow(*row) for row in conn.execute(SELECT_RAW, (after_id,)).fetchall()]


def process_all(raw_db, raws: list[RawRow], size: int, cache: Cache | None = None):
    cache = cache or Cache()
    outcomes = []
    with raw_db.connect("processor") as conn:
        store = DbStore(conn, "test")
        for start in range(0, len(raws), size):
            outcomes += run_batch(store, raws[start : start + size], cache)
    return outcomes


def stored(raw_db) -> dict[int, tuple]:
    with raw_db.connect() as conn:
        rows = conn.execute(
            "SELECT raw_id, result, error_stage, error_code, duplicate_of FROM raw_processing"
        ).fetchall()
    return {row[0]: row[1:] for row in rows}


@pytest.mark.parametrize(
    "name", ["mapping_rules", "duplicates_and_conflicts", "garbage", "mqtt_outage"]
)
def test_ergebnisse_wie_im_manifest(raw_db, name):
    manifest = run_scenario(SCENARIOS[name], seed=0, start=START)
    raws = land(raw_db, manifest)
    process_all(raw_db, raws, 25)
    result = stored(raw_db)
    assert len(result) == len(raws)
    for raw, sent in zip(raws, manifest.sent, strict=True):
        result_row = result[raw.id]
        e = sent.expect
        assert result_row[:2] == (e.result, e.stage), (sent, result_row)
        if e.code is not None:
            assert result_row[2] == e.code, (sent, result_row)
    with raw_db.connect() as conn:
        assert conn.execute("SELECT count(*) FROM processing_anomalies").fetchone() == (
            0,
        )
        assert conn.execute("SELECT count(*) FROM processing_backlog").fetchone() == (0,)


def test_kopien_ueber_die_db_nach_neustart(raw_db):
    """Zweiter Durchlauf derselben Nachrichten mit leerem Cache (Neustart): Der Cache
    kommt aus der DB, die ersten Kopien aus raw_processing."""
    manifest = run_scenario(SCENARIOS["mapping_rules"], seed=0, start=START)
    first = land(raw_db, manifest)
    process_all(raw_db, first, 1000)
    again = land(raw_db, manifest, after_id=first[-1].id)
    outcomes = process_all(raw_db, again, 1000, cache=Cache())
    by_id = {raw.id: o for raw, o in outcomes}
    originals = {r.payload: r.id for r in first}
    for raw in again:
        o = by_id[raw.id]
        if (raw.topic or "").endswith("/status"):
            assert o.result == "ok"  # status hat keinen Schlüssel
        elif o.result in {"duplicate", "conflict"}:
            assert o.duplicate_of is not None and o.duplicate_of < raw.id
        else:
            # Kopien von Nachrichten, die schon beim ersten Mal scheiterten
            assert o.result in {"error", "ignored"}, (raw, o)
    duplicates = [raw for raw in again if by_id[raw.id].result == "duplicate"]
    assert duplicates
    assert all(by_id[r.id].duplicate_of == originals[r.payload] for r in duplicates)


def test_tabellen_nach_happy_path(raw_db):
    manifest = run_scenario(SCENARIOS["happy_path"], seed=0, start=START)
    process_all(raw_db, land(raw_db, manifest), 10)
    with raw_db.connect() as conn:
        runs = conn.execute(
            "SELECT state, end_reason, n_data, is_placeholder FROM runs_current"
        ).fetchall()
        measurements = conn.execute("SELECT count(*) FROM measurements").fetchone()
        events = conn.execute(
            "SELECT old_state, new_state, trigger FROM run_events ORDER BY id"
        ).fetchall()
        boots = conn.execute("SELECT is_placeholder, fw FROM boots").fetchall()
    assert runs == [("finished", "duration", 30, False)]
    assert measurements == (30,)
    assert events == [(None, "running", "run_start"), ("running", "finished", "run_end")]
    assert boots == [(False, "0.3.0-sim")]


def test_trigger_fehler_haelt_an(raw_db):
    """Eine Stand-Zeile ohne Original (der Trigger lehnt sie ab) ist ein Bug: Halted."""
    manifest = run_scenario(SCENARIOS["happy_path"], seed=0, start=START)
    raws = land(raw_db, manifest)
    ghost = RawRow(
        raws[-1].id + 1000, raws[0].ts_received, "mqtt", "x", topic="thesis/x/y"
    )
    with pytest.raises(Halted) as caught:
        process_all(raw_db, [*raws[:5], ghost], 1000)
    assert caught.value.raw.id == ghost.id
