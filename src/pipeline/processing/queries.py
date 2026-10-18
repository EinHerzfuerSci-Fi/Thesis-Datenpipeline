"""Lesen aus der DB für einen Batch: fehlende Einträge des Caches und erste Kopien
(docs/plan-processor.md 5.5, P7).

Je Tabelle bzw. Schlüsselform eine Abfrage pro Batch, über ``unnest`` der Schlüssel. Die
Suche nach ersten Kopien steht je Schlüsselform in einer eigenen Abfrage, damit
PostgreSQL den passenden partiellen Index nutzt (``raw_processing_first_*``).
"""

from collections.abc import Iterable, Sequence
from typing import Any, LiteralString

import psycopg
from psycopg.rows import dict_row

from pipeline.processing.dedup import Wanted
from pipeline.processing.keys import BootKey, BootRef, DataKey, RecordKey, RunRef, UuidKey
from pipeline.processing.parse import Parsed
from pipeline.processing.rows import RawRow
from pipeline.processing.state import BootState, Cache, FirstOf, RunState, SessionState

BOOT_INFO_COLUMNS = (
    "fw",
    "device_name",
    "reset_cause",
    "has_ds18b20",
    "has_dht22",
    "has_tcs3448",
    "ds18b20_rom",
    "ds18b20_resolution_bits",
    "tcs_smux_mode",
    "tcs_agc",
    "led_nir_peak_nm",
    "led_blue_peak_nm",
    "led_vis_peak_nm",
    "led_nir_pin",
    "led_blue_pin",
    "led_vis_pin",
    "pio_hz",
    "pio_prog",
    "pwm_hz",
    "pwm_sync",
    "sd_total_b",
    "sd_free_b",
    "ts_device",
    "ts_device_reported",
    "ts_quality",
    "uptime_ms",
    "ts_received",
    "source",
)
RUN_START_COLUMNS = (
    "session_id",
    "planned_duration_s",
    "start_cmd_id",
    "ts_start",
    "ts_quality_start",
    "uptime_start_ms",
    "seq_start",
    "profile",
    "sample_interval_ms",
    "capture_sequence",
    "capture_settle_ms",
    "capture_on_ms",
    "gain_mode",
    "gain_stages",
)
RUN_END_COLUMNS = (
    "stop_cmd_id",
    "ts_end",
    "ts_quality_end",
    "uptime_end_ms",
    "seq_end",
    "n_data",
    "end_reason",
)
UUID_COLUMNS = frozenset({"session_id", "start_cmd_id", "stop_cmd_id"})


# Cache


def load_cache(conn: psycopg.Connection, cache: Cache, parsed: Iterable[Parsed]) -> None:
    """Geräte, Boots, Messreihen und Sessions des Batches, die der Cache noch nicht kennt,
    aus der DB laden. Fehlt ein Schlüssel danach, gibt es die Zeile nicht."""
    devices: set[str] = set()
    boots: set[BootRef] = set()
    runs: set[RunRef] = set()
    sessions: set[str] = set()
    for p in parsed:
        if p.device_id is not None:
            devices.add(p.device_id)
        record = p.record
        if record is not None:
            boots.add(BootRef(record.device_id, record.boot))
            if record.run is not None:
                runs.add(RunRef(record.device_id, record.run))
        referenced = getattr(p.model, "session", None)
        own = getattr(p.model, "id", None) if p.kind == "session" else None
        sessions.update(s for s in (referenced, own) if isinstance(s, str))
    _load_devices(conn, cache, devices - cache.devices)
    _load_boots(conn, cache, boots - cache.boots.keys())
    _load_runs(conn, cache, runs - cache.runs.keys())
    _load_sessions(conn, cache, sessions - cache.sessions.keys())


def _load_devices(conn: psycopg.Connection, cache: Cache, wanted: set[str]) -> None:
    if not wanted:
        return
    rows = conn.execute(
        "SELECT device_id FROM devices WHERE device_id = ANY(%s::text[])", (list(wanted),)
    ).fetchall()
    cache.devices.update(row[0] for row in rows)


def _load_boots(conn: psycopg.Connection, cache: Cache, wanted: set[BootRef]) -> None:
    if not wanted:
        return
    query: LiteralString = (
        "SELECT b.* FROM boots b"
        " JOIN unnest(%s::text[], %s::int[]) AS k(device_id, boot_id)"
        " ON b.device_id = k.device_id AND b.boot_id = k.boot_id"
    )
    refs = list(wanted)
    with conn.cursor(row_factory=dict_row) as cur:
        for row in cur.execute(
            query, ([r.device_id for r in refs], [r.boot_id for r in refs])
        ):
            info = (
                None if row["is_placeholder"] else {c: row[c] for c in BOOT_INFO_COLUMNS}
            )
            boot = BootState(
                row["device_id"],
                row["boot_id"],
                row["created_at"],
                row["ts_anchor"],
                is_placeholder=row["is_placeholder"],
                info=info,
            )
            cache.boots[boot.ref] = boot


def _load_runs(conn: psycopg.Connection, cache: Cache, wanted: set[RunRef]) -> None:
    if not wanted:
        return
    # Die Quelle von Start und Ende steht nur in run_events (runs hat keine Spalte dafür).
    query: LiteralString = (
        "SELECT r.*,"
        " (SELECT e.source FROM run_events e WHERE e.device_id = r.device_id"
        "  AND e.run_id = r.run_id AND e.trigger = 'run_start' ORDER BY e.id LIMIT 1)"
        "  AS start_source,"
        " (SELECT e.source FROM run_events e WHERE e.device_id = r.device_id"
        "  AND e.run_id = r.run_id AND e.trigger = 'run_end' ORDER BY e.id LIMIT 1)"
        "  AS end_source"
        " FROM runs r JOIN unnest(%s::text[], %s::int[]) AS k(device_id, run_id)"
        " ON r.device_id = k.device_id AND r.run_id = k.run_id"
    )
    refs = list(wanted)
    with conn.cursor(row_factory=dict_row) as cur:
        for row in cur.execute(
            query, ([r.device_id for r in refs], [r.run_id for r in refs])
        ):
            start = None if row["is_placeholder"] else _columns(row, RUN_START_COLUMNS)
            end = None if row["state"] == "running" else _columns(row, RUN_END_COLUMNS)
            run = RunState(
                row["device_id"],
                row["run_id"],
                row["boot_id"],
                row["created_at"],
                is_placeholder=row["is_placeholder"],
                state=row["state"],
                start=start,
                end=end,
                start_source=row["start_source"] if start else None,
                end_source=row["end_source"] if end else None,
            )
            cache.runs[run.ref] = run


def _load_sessions(conn: psycopg.Connection, cache: Cache, wanted: set[str]) -> None:
    if not wanted:
        return
    query: LiteralString = (
        "SELECT session_id::text, is_placeholder, title, variety, created_at, ts_received"
        " FROM sessions WHERE session_id = ANY(%s::uuid[])"
    )
    with conn.cursor(row_factory=dict_row) as cur:
        for row in cur.execute(query, (list(wanted),)):
            fields = None
            if not row["is_placeholder"]:
                fields = {c: row[c] for c in ("title", "variety", "created_at")}
            session = SessionState(
                row["session_id"], row["ts_received"], row["is_placeholder"], fields
            )
            cache.sessions[session.session_id] = session


def _columns(row: dict[str, Any], columns: Sequence[str]) -> dict[str, Any]:
    return {
        c: str(row[c]) if c in UUID_COLUMNS and row[c] is not None else row[c]
        for c in columns
    }


# Erste Kopien


_FIRST_DATA: LiteralString = (
    "SELECT k.i, m.id, m.ts_received, m.source, m.payload, m.topic, m.device_id,"
    " m.import_id, m.line_no, m.mqtt_dup, m.mqtt_retained, m.decode_note"
    " FROM unnest(%s::text[], %s::int[], %s::int[],"
    " %s::text[], %s::timestamptz[]) WITH ORDINALITY AS k(device_id, run_id, seq, source,"
    " since, i)"
    " CROSS JOIN LATERAL (SELECT p.raw_id, p.ts_received FROM raw_processing p"
    "  WHERE p.kind = 'data' AND p.result IN ('ok', 'superseded')"
    "  AND p.device_id = k.device_id AND p.run_id = k.run_id AND p.seq = k.seq"
    "  AND p.source = k.source AND p.ts_received >= k.since"
    "  ORDER BY p.ts_received, p.raw_id LIMIT 1) f"
    " JOIN raw_messages m ON m.id = f.raw_id AND m.ts_received = f.ts_received"
)

_FIRST_BOOT: LiteralString = (
    "SELECT k.i, m.id, m.ts_received, m.source, m.payload, m.topic, m.device_id,"
    " m.import_id, m.line_no, m.mqtt_dup, m.mqtt_retained, m.decode_note"
    " FROM unnest(%s::text[], %s::int[], %s::text[],"
    " %s::int[], %s::text[], %s::timestamptz[]) WITH ORDINALITY AS k(device_id, boot_id,"
    " kind, seq, source, since, i)"
    " CROSS JOIN LATERAL (SELECT p.raw_id, p.ts_received FROM raw_processing p"
    "  WHERE p.kind <> 'data' AND p.seq IS NOT NULL AND p.result IN ('ok', 'superseded')"
    "  AND p.device_id = k.device_id AND p.boot_id = k.boot_id AND p.kind = k.kind"
    "  AND p.seq = k.seq AND p.source = k.source AND p.ts_received >= k.since"
    "  ORDER BY p.ts_received, p.raw_id LIMIT 1) f"
    " JOIN raw_messages m ON m.id = f.raw_id AND m.ts_received = f.ts_received"
)

_FIRST_UUID: LiteralString = (
    "SELECT k.i, m.id, m.ts_received, m.source, m.payload, m.topic, m.device_id,"
    " m.import_id, m.line_no, m.mqtt_dup, m.mqtt_retained, m.decode_note"
    " FROM unnest(%s::text[], %s::uuid[])"
    " WITH ORDINALITY AS k(kind, record_uuid, i)"
    " CROSS JOIN LATERAL (SELECT p.raw_id, p.ts_received FROM raw_processing p"
    "  WHERE p.record_uuid IS NOT NULL AND p.result IN ('ok', 'superseded')"
    "  AND p.kind = k.kind AND p.record_uuid = k.record_uuid"
    "  ORDER BY p.ts_received, p.raw_id LIMIT 1) f"
    " JOIN raw_messages m ON m.id = f.raw_id AND m.ts_received = f.ts_received"
)

_FILLER: LiteralString = (
    "SELECT p.raw_id FROM raw_processing p"
    " WHERE p.kind <> 'data' AND p.seq IS NOT NULL AND p.result IN ('ok', 'superseded')"
    " AND p.device_id = %s AND p.boot_id = %s AND p.kind = %s AND p.source = %s"
    " AND (%s::int IS NULL OR p.seq = %s::int)"
    " ORDER BY p.ts_received, p.raw_id LIMIT 1"
)


class DbFirstCopies:
    """``FirstCopies`` über ``raw_processing`` und ``raw_messages``."""

    def __init__(self, conn: psycopg.Connection) -> None:
        self._conn = conn

    def find(self, wanted: Sequence[Wanted]) -> dict[RecordKey, RawRow]:
        found: dict[RecordKey, RawRow] = {}
        data = [w for w in wanted if isinstance(w.key, DataKey)]
        boot = [w for w in wanted if isinstance(w.key, BootKey)]
        uuid = [w for w in wanted if isinstance(w.key, UuidKey)]
        if data:
            keys = [w.key for w in data if isinstance(w.key, DataKey)]
            params = (
                [k.device_id for k in keys],
                [k.run_id for k in keys],
                [k.seq for k in keys],
                [k.source for k in keys],
                [w.since for w in data],
            )
            found |= self._lookup(_FIRST_DATA, params, keys)
        if boot:
            keys = [w.key for w in boot if isinstance(w.key, BootKey)]
            params = (
                [k.device_id for k in keys],
                [k.boot_id for k in keys],
                [k.kind for k in keys],
                [k.seq for k in keys],
                [k.source for k in keys],
                [w.since for w in boot],
            )
            found |= self._lookup(_FIRST_BOOT, params, keys)
        if uuid:
            keys = [w.key for w in uuid if isinstance(w.key, UuidKey)]
            params = ([k.kind for k in keys], [k.record_uuid for k in keys])
            found |= self._lookup(_FIRST_UUID, params, keys)
        return found

    def _lookup(
        self,
        query: LiteralString,
        params: tuple[list[Any], ...],
        keys: Sequence[RecordKey],
    ) -> dict[RecordKey, RawRow]:
        result: dict[RecordKey, RawRow] = {}
        for i, *raw in self._conn.execute(query, params).fetchall():
            result[keys[i - 1]] = RawRow(*raw)
        return result

    def find_filler(self, first: FirstOf) -> int | None:
        row = self._conn.execute(
            _FILLER,
            (
                first.device_id,
                first.boot_id,
                first.kind,
                first.source,
                first.seq,
                first.seq,
            ),
        ).fetchone()
        return None if row is None else row[0]
