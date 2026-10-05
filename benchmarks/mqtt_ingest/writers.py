"""Schreibstrategien für einen Batch in die Rohdaten-DB.

Alle Strategien schreiben einen Batch in **einer** Transaktion: ``raw_messages`` ohne
Konfliktbehandlung (Duplikate bleiben erhalten, ADR 0001, A4), ``measurements`` und
``tcs_captures`` mit ``ON CONFLICT DO NOTHING`` (idempotent, architecture.md §4.4).

- ``naive``: ein ``execute`` pro Zeile, ein Roundtrip pro Zeile
- ``executemany``: psycopg 3 schickt die Zeilen im Pipeline-Modus, wenige Roundtrips
- ``unnest``: ein ``INSERT … SELECT FROM unnest(array, …)`` pro Tabelle
- ``copy``: ``COPY`` direkt in ``raw_messages``; für die Datentabellen ``COPY`` in eine
  temporäre Tabelle und ``INSERT … SELECT … ON CONFLICT DO NOTHING``
"""

from collections.abc import Callable

import psycopg
from psycopg import sql
from rows import (
    MEAS_COLS,
    MEAS_TYPES,
    RAW_COLS,
    RAW_TYPES,
    TCS_COLS,
    TCS_TYPES,
    Rows,
)

type Writer = Callable[[psycopg.Connection, Rows], None]

_TABLES = (
    ("raw_messages", RAW_COLS, RAW_TYPES, False),
    ("measurements", MEAS_COLS, MEAS_TYPES, True),
    ("tcs_captures", TCS_COLS, TCS_TYPES, True),
)


def _insert(table: str, cols: tuple[str, ...], on_conflict: bool) -> sql.Composed:
    q = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        sql.Identifier(table),
        sql.SQL(", ").join(map(sql.Identifier, cols)),
        sql.SQL(", ").join(sql.Placeholder() * len(cols)),
    )
    if on_conflict:
        q += sql.SQL(" ON CONFLICT DO NOTHING")
    return q


def _rows_of(rows: Rows) -> tuple[list[tuple], ...]:
    return rows.raw, rows.meas, rows.tcs


def write_naive(conn: psycopg.Connection, rows: Rows) -> None:
    with conn.transaction(), conn.cursor() as cur:
        for (table, cols, _, oc), data in zip(_TABLES, _rows_of(rows), strict=True):
            q = _insert(table, cols, oc)
            for r in data:
                cur.execute(q, r)


def write_executemany(conn: psycopg.Connection, rows: Rows) -> None:
    with conn.transaction(), conn.cursor() as cur:
        for (table, cols, _, oc), data in zip(_TABLES, _rows_of(rows), strict=True):
            if data:
                cur.executemany(_insert(table, cols, oc), data)


def write_unnest(conn: psycopg.Connection, rows: Rows) -> None:
    with conn.transaction(), conn.cursor() as cur:
        for (table, cols, types, oc), data in zip(_TABLES, _rows_of(rows), strict=True):
            if not data:
                continue
            q = sql.SQL("INSERT INTO {} ({}) SELECT * FROM unnest({})").format(
                sql.Identifier(table),
                sql.SQL(", ").join(map(sql.Identifier, cols)),
                sql.SQL(", ").join(
                    sql.SQL("{}::{}[]").format(sql.Placeholder(), sql.SQL(t))
                    for t in types
                ),
            )
            if oc:
                q += sql.SQL(" ON CONFLICT DO NOTHING")
            cur.execute(q, [list(col) for col in zip(*data, strict=True)])


def write_copy(conn: psycopg.Connection, rows: Rows) -> None:
    with conn.transaction(), conn.cursor() as cur:
        for table, _, _, oc in _TABLES:
            if not oc:
                continue
            # Einmal pro Verbindung; ON COMMIT DELETE ROWS leert sie nach jedem Batch.
            cur.execute(
                sql.SQL(
                    "CREATE TEMP TABLE IF NOT EXISTS {} (LIKE {}) ON COMMIT DELETE ROWS"
                ).format(sql.Identifier(f"stage_{table}"), sql.Identifier(table))
            )
        for (table, cols, _, oc), data in zip(_TABLES, _rows_of(rows), strict=True):
            if not data:
                continue
            target = f"stage_{table}" if oc else table
            col_list = sql.SQL(", ").join(map(sql.Identifier, cols))
            with cur.copy(
                sql.SQL("COPY {} ({}) FROM STDIN").format(
                    sql.Identifier(target), col_list
                )
            ) as cp:
                for r in data:
                    cp.write_row(r)
            if oc:
                cur.execute(
                    sql.SQL(
                        "INSERT INTO {} ({}) SELECT {} FROM {} ON CONFLICT DO NOTHING"
                    ).format(
                        sql.Identifier(table),
                        col_list,
                        col_list,
                        sql.Identifier(target),
                    )
                )


WRITERS: dict[str, Writer] = {
    "naive": write_naive,
    "executemany": write_executemany,
    "unnest": write_unnest,
    "copy": write_copy,
}
