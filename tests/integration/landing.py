"""Rohdaten anlanden und verarbeiten wie MQTT-Ingestor, SD-Importer und processor, ohne
deren Dienste (für test_processing_imports und test_source_comparison)."""

import hashlib
import json
from datetime import UTC, datetime

from containers import RawDb

from picosim.scenarios import SCENARIOS
from picosim.world import run_scenario
from pipeline.common.raw_store import RawMessage, copy_raw_messages
from pipeline.processing.batch import DbStore, run_batch
from pipeline.processing.imports import ImportCloser
from pipeline.processing.rows import RawRow
from pipeline.processing.state import Cache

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
