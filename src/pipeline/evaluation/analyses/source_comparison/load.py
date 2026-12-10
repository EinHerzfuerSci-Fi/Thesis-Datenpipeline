"""Einen Boot aus der Rohdaten-DB laden (plan-abgleich.md 4.2), Rolle ``evaluator``.

Alle Abfragen eines Boots laufen in einer Transaktion ``REPEATABLE READ``, damit sie
denselben Stand sehen, während der processor weiterschreibt.
"""

from typing import Any

import pandas as pd
import psycopg
from psycopg import sql
from psycopg.abc import QueryNoTemplate

from pipeline.evaluation.analyses.source_comparison.boot import BootData
from pipeline.evaluation.analyses.source_comparison.compare import DATA_TABLES

# Für einen Boot fest, nicht verglichen.
_CONSTANT = ("device_id", "boot_id")

_RUNS_SQL = """
SELECT run_id, n_data FROM runs WHERE device_id = %(device_id)s AND boot_id = %(boot_id)s
"""

# runs (k = run) und boots (k = info): Die zweite Quelle wird superseded und nicht
# geschrieben (ADR 0009), also Vorhandensein aus raw_processing; up kommt aus dem
# Original, die Zeile ist gültig (ok/superseded). Nutzt raw_processing_first_boot.
_PRESENCE_SQL = """
SELECT p.kind, p.source, p.seq,
       round((m.payload::jsonb ->> 'up')::numeric * 1000)::bigint AS uptime_ms
FROM raw_processing p
JOIN raw_messages m ON m.id = p.raw_id AND m.ts_received = p.ts_received
WHERE p.device_id = %(device_id)s
  AND p.boot_id = %(boot_id)s
  AND p.kind IN ('run', 'info')
  AND p.seq IS NOT NULL
  AND p.result IN ('ok', 'superseded')
"""

_PRESENCE_TABLE = {"run": "runs", "info": "boots"}


def _frame(cur: psycopg.Cursor[Any]) -> pd.DataFrame:
    columns = [c.name for c in cur.description or ()]
    return pd.DataFrame(cur.fetchall(), columns=columns)


def _query(
    conn: psycopg.Connection, query: QueryNoTemplate, params: dict[str, Any]
) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(query, params)
        return _frame(cur)


def _data_table(
    conn: psycopg.Connection, table: str, run_scope: bool, params: dict[str, Any]
) -> pd.DataFrame:
    # measurements/tcs_captures über die Runs des Boots, damit der Primärschlüssel
    # (device_id, run_id, …) greift; die übrigen haben (device_id, boot_id, …).
    where = (
        "device_id = %(device_id)s AND run_id = ANY(%(run_ids)s) AND boot_id = %(boot_id)s"
        if run_scope
        else "device_id = %(device_id)s AND boot_id = %(boot_id)s"
    )
    template = "SELECT * FROM {} WHERE " + where  # noqa: S608 (nur Literale)
    query = sql.SQL(template).format(sql.Identifier(table))
    return _query(conn, query, params).drop(columns=list(_CONSTANT))


def load_boot(conn: psycopg.Connection, device_id: str, boot_id: int) -> BootData:
    """Zeilen beider Quellen aller verglichenen Tabellen eines Boots."""
    params: dict[str, Any] = {"device_id": device_id, "boot_id": boot_id}
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        runs = _query(conn, _RUNS_SQL, params)
        params["run_ids"] = [int(r) for r in runs["run_id"]]
        tables = {
            spec.name: _data_table(conn, spec.name, spec.run_scope, params)
            for spec in DATA_TABLES
        }
        presence = _query(conn, _PRESENCE_SQL, params)
    for kind, table in _PRESENCE_TABLE.items():
        tables[table] = (
            presence[presence["kind"] == kind].drop(columns="kind").reset_index(drop=True)
        )
    runs["n_data"] = runs["n_data"].astype("Int64")
    return BootData(device_id, boot_id, tables, runs)
