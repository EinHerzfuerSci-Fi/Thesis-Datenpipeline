"""Schreiben eines Batches in einer Transaktion (docs/plan-processor.md 5.4).

Reihenfolge wegen der Fremdschlüssel: ``devices`` → ``sessions`` → ``boots`` → ``runs`` →
``run_events`` → ``run_captures`` und Datentabellen → ``raw_processing``. Metadaten mit ihrem Endzustand im
Batch: neue Zeilen per ``INSERT … ON CONFLICT DO NOTHING`` (I8), geänderte per ``UPDATE``
der Spalten, die ``processor`` ändern darf. Datentabellen und Stand-Zeilen per ``COPY``
direkt in die Zieltabelle, ohne ``ON CONFLICT`` (O1): Eine Kollision ist ein Fehler, den
das Halbieren findet.
"""

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from pipeline.processing.queries import (
    BOOT_INFO_COLUMNS,
    RUN_END_COLUMNS,
    RUN_START_COLUMNS,
)
from pipeline.processing.rows import Outcome, RawRow
from pipeline.processing.state import BootState, Overlay, RunState, SessionState

STAND_COLUMNS = (
    "raw_id",
    "ts_received",
    "processor_version",
    "result",
    "error_stage",
    "error_code",
    "error",
    "kind",
    "schema_version",
    "device_id",
    "source",
    "boot_id",
    "run_id",
    "seq",
    "record_uuid",
    "duplicate_of",
)

# Tabellen in der Reihenfolge, in der sie geschrieben werden (Fremdschlüssel).
DATA_TABLES = (
    "run_captures",
    "measurements",
    "tcs_captures",
    "telemetry",
    "alerts",
    "errors",
    "logs",
    "command_acks",
    "commands",
    "device_status",
    "annotations",
    "run_tags",
)


def write_batch(
    conn: psycopg.Connection,
    overlay: Overlay,
    outcomes: Sequence[tuple[RawRow, Outcome]],
    version: str,
) -> None:
    """Alles eines Batches in der laufenden Transaktion von ``conn`` schreiben."""
    _devices(conn, overlay.devices)
    for session_id, session in overlay.sessions.items():
        _session(conn, session, new=session_id in overlay.new_sessions)
    for ref, boot in overlay.boots.items():
        _boot(conn, boot, new=ref in overlay.new_boots)
    for ref, run in overlay.runs.items():
        _run(conn, run, new=ref in overlay.new_runs)
    _events(conn, overlay)
    by_table: dict[str, list[Mapping[str, Any]]] = {}
    for row in overlay.rows:
        by_table.setdefault(row.table, []).append(row.values)
    for table in DATA_TABLES:
        if rows := by_table.pop(table, None):
            copy_rows(conn, table, rows)
    if by_table:
        msg = f"unbekannte Tabellen: {sorted(by_table)}"
        raise ValueError(msg)
    write_outcomes(conn, outcomes, version)


def write_outcomes(
    conn: psycopg.Connection, outcomes: Iterable[tuple[RawRow, Outcome]], version: str
) -> None:
    """Stand-Zeilen per ``COPY`` nach ``raw_processing``."""
    rows = [
        {
            "raw_id": raw.id,
            "ts_received": raw.ts_received,
            "processor_version": version,
            "result": o.result,
            "error_stage": o.error_stage,
            "error_code": o.error_code,
            "error": o.error,
            "kind": o.kind,
            "schema_version": o.schema_version,
            "device_id": o.device_id,
            "source": raw.source,
            "boot_id": o.boot_id,
            "run_id": o.run_id,
            "seq": o.seq,
            "record_uuid": o.record_uuid,
            "duplicate_of": o.duplicate_of,
        }
        for raw, o in outcomes
    ]
    if rows:
        copy_rows(conn, "raw_processing", rows)


def copy_rows(
    conn: psycopg.Connection, table: str, rows: Sequence[Mapping[str, Any]]
) -> None:
    columns = list(rows[0])
    query = sql.SQL("COPY {} ({}) FROM STDIN").format(
        sql.Identifier(table), sql.SQL(", ").join(map(sql.Identifier, columns))
    )
    with conn.cursor() as cur, cur.copy(query) as copy:
        for row in rows:
            copy.write_row([_adapt(row[c]) for c in columns])


def _adapt(value: Any) -> Any:
    return Jsonb(value) if isinstance(value, dict) else value


# Metadaten


def _devices(conn: psycopg.Connection, devices: Mapping[str, Any]) -> None:
    if devices:
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO devices (device_id, first_seen) VALUES (%s, %s)"
                " ON CONFLICT DO NOTHING",
                list(devices.items()),
            )


def _session(conn: psycopg.Connection, s: SessionState, *, new: bool) -> None:
    values: dict[str, Any] = {
        "is_placeholder": s.is_placeholder,
        "ts_received": s.ts_received,
        **(s.fields or {}),
    }
    _upsert(conn, "sessions", {"session_id": s.session_id}, values, new=new)


def _boot(conn: psycopg.Connection, b: BootState, *, new: bool) -> None:
    values: dict[str, Any] = {"is_placeholder": b.is_placeholder}
    if b.info is not None:
        values |= {c: b.info[c] for c in BOOT_INFO_COLUMNS}
    if new:
        values |= {"created_at": b.created_at, "ts_anchor": b.ts_anchor}
    _upsert(
        conn, "boots", {"device_id": b.device_id, "boot_id": b.boot_id}, values, new=new
    )


def _run(conn: psycopg.Connection, r: RunState, *, new: bool) -> None:
    values: dict[str, Any] = {
        "is_placeholder": r.is_placeholder,
        "state": r.state,
        **{c: (r.start or {}).get(c) for c in RUN_START_COLUMNS},
        **{c: (r.end or {}).get(c) for c in RUN_END_COLUMNS},
    }
    if new:
        values |= {"boot_id": r.boot_id, "created_at": r.created_at}
    _upsert(conn, "runs", {"device_id": r.device_id, "run_id": r.run_id}, values, new=new)


def _upsert(
    conn: psycopg.Connection,
    table: str,
    key: Mapping[str, Any],
    values: Mapping[str, Any],
    *,
    new: bool,
) -> None:
    """Neue Zeile: ``INSERT … ON CONFLICT DO NOTHING``; bekannte: ``UPDATE`` der Werte."""
    if new:
        columns = [*key, *values]
        query = sql.SQL("INSERT INTO {} ({}) VALUES ({}) ON CONFLICT DO NOTHING").format(
            sql.Identifier(table),
            sql.SQL(", ").join(map(sql.Identifier, columns)),
            sql.SQL(", ").join(sql.Placeholder() * len(columns)),
        )
        conn.execute(query, [*key.values(), *values.values()])
        return
    query = sql.SQL("UPDATE {} SET {} WHERE {}").format(
        sql.Identifier(table),
        sql.SQL(", ").join(sql.SQL("{} = %s").format(sql.Identifier(c)) for c in values),
        sql.SQL(" AND ").join(sql.SQL("{} = %s").format(sql.Identifier(c)) for c in key),
    )
    conn.execute(query, [*values.values(), *key.values()])


def _events(conn: psycopg.Connection, overlay: Overlay) -> None:
    if overlay.events:
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO run_events (device_id, run_id, ts, old_state, new_state,"
                " trigger, source, detail) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                [
                    (
                        e.device_id,
                        e.run_id,
                        e.ts,
                        e.old_state,
                        e.new_state,
                        e.trigger,
                        e.source,
                        e.detail,
                    )
                    for e in overlay.events
                ],
            )
