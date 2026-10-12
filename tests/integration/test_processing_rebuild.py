"""Neuaufbau (plan-processor.md 9; Schritt 10): Er ergibt dieselben Tabellen wie der erste
Lauf, setzt Importe zurück, bricht ab, solange ein processor die Sperre hält, und kennt
jede Tabelle, die der processor schreibt."""

import hashlib
from datetime import UTC, datetime
from typing import Any

import pytest
from containers import RawDb
from psycopg import sql

from picosim.scenarios import SCENARIOS
from picosim.world import run_scenario
from pipeline.common.config.pipeline import PROCESSOR_LOCK_ID
from pipeline.common.decode import decode_payload
from pipeline.common.raw_store import RawMessage, copy_raw_messages
from pipeline.common.topics import classify
from pipeline.migrate.rebuild import _TRUNCATE, PROJECTION_TABLES, RebuildError, rebuild
from pipeline.processing.batch import DbStore, run_batch
from pipeline.processing.imports import ImportCloser
from pipeline.processing.rows import RawRow
from pipeline.processing.state import Cache

pytestmark = pytest.mark.integration

START = 1_790_812_800.0
IMPORTED = datetime(2026, 10, 2, 9, 0, tzinfo=UTC)
SELECT_ALL = (
    "SELECT id, ts_received, source, payload, topic, device_id, import_id, line_no,"
    " mqtt_dup, mqtt_retained, decode_note FROM raw_messages ORDER BY ts_received, id"
)
# Spalten, die beim Neuaufbau anders sein dürfen.
VOLATILE = {"processed_at"}


def land(raw_db: RawDb) -> None:
    """MQTT-Nachrichten aus mapping_rules und dieselben Pico-Nachrichten als SD-Import."""
    manifest = run_scenario(SCENARIOS["mapping_rules"], seed=0, start=START)
    mqtt = []
    for s in manifest.sent:
        decoded = decode_payload(s.payload)
        mqtt.append(
            RawMessage(
                ts_received=datetime.fromtimestamp(s.t, UTC),
                source="mqtt",
                payload=decoded.text,
                topic=s.topic,
                device_id=classify(s.topic).sender_device_id,
                mqtt_dup=False,
                mqtt_retained=s.retain,
                decode_note=decoded.note,
            )
        )
    lines = [s.payload.decode() for s in manifest.generated if s.sender != "laptop"]
    with raw_db.connect("ingestor") as conn, conn.transaction():
        copy_raw_messages(conn, mqtt)
        row = conn.execute(
            "INSERT INTO imports (file_hash, file_name, archive_path, imported_at, status,"
            " lines_total) VALUES (%s, 'p.jsonl', 'archive/p.jsonl', %s, 'landed', %s)"
            " RETURNING import_id",
            (hashlib.sha256(b"rebuild").hexdigest(), IMPORTED, len(lines)),
        ).fetchone()
        assert row is not None
        copy_raw_messages(
            conn,
            [
                RawMessage(IMPORTED, "sd", line, import_id=row[0], line_no=i)
                for i, line in enumerate(lines, start=1)
            ],
        )


def process_everything(raw_db: RawDb) -> None:
    """Wie ein processor nach dem Start: alles in Sortierfolge, dann SD-Abschluss."""
    with raw_db.connect() as conn:
        raws = [RawRow(*r) for r in conn.execute(SELECT_ALL).fetchall()]
    cache = Cache()
    with raw_db.connect("processor") as conn:
        store = DbStore(conn, "test")
        for start in range(0, len(raws), 40):
            run_batch(store, raws[start : start + 40], cache)
        ImportCloser().run(conn)


def snapshot(raw_db: RawDb) -> dict[str, list[Any]]:
    tables: dict[str, list[Any]] = {}
    with raw_db.connect() as conn:
        for table in PROJECTION_TABLES:
            columns = [
                r[0]
                for r in conn.execute(
                    "SELECT column_name FROM information_schema.columns"
                    " WHERE table_name = %s ORDER BY ordinal_position",
                    (table,),
                ).fetchall()
                if r[0] not in VOLATILE
            ]
            query = sql.SQL("SELECT {} FROM {}").format(
                sql.SQL(", ").join(map(sql.Identifier, columns)), sql.Identifier(table)
            )
            rows = conn.execute(query).fetchall()
            tables[table] = sorted(rows, key=repr)
    return tables


def test_neuaufbau_ergibt_dieselben_tabellen(raw_db):
    land(raw_db)
    process_everything(raw_db)
    before = snapshot(raw_db)
    assert before["measurements"] and before["run_events"] and before["raw_processing"]
    assert raw_db.scalar("SELECT status FROM imports") in {"complete", "incomplete"}
    with raw_db.connect() as conn:
        result = rebuild(conn)
    assert result.imports_reset == 1
    assert result.raw_messages == raw_db.scalar("SELECT count(*) FROM raw_messages")
    assert raw_db.scalar("SELECT count(*) FROM raw_processing") == 0
    assert raw_db.scalar("SELECT status FROM imports") == "landed"
    process_everything(raw_db)
    assert snapshot(raw_db) == before


def test_abbruch_solange_ein_processor_laeuft(raw_db):
    land(raw_db)
    process_everything(raw_db)
    with raw_db.connect("processor") as holder:
        holder.execute("SELECT pg_advisory_lock(%s)", (PROCESSOR_LOCK_ID,))
        with pytest.raises(RebuildError), raw_db.connect() as conn:
            rebuild(conn)
    assert raw_db.scalar("SELECT count(*) FROM raw_processing") > 0


def test_tabellenliste_vollstaendig(raw_db):
    """Jede Tabelle mit Schreibrecht für processor steht in der Liste (und im TRUNCATE)."""
    with raw_db.connect() as conn:
        written = {
            r[0]
            for r in conn.execute(
                "SELECT DISTINCT table_name FROM information_schema.table_privileges"
                " WHERE grantee = 'processor' AND privilege_type = 'INSERT'"
            ).fetchall()
        }
    assert written | {"clock_corrections"} == set(PROJECTION_TABLES)
    assert all(table in _TRUNCATE for table in PROJECTION_TABLES)
