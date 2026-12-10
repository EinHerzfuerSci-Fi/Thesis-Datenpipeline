"""Ergebnisse schreiben: Details als Parquet, Zusammenfassung in der Ergebnis-DB
(ADR 0013, D; plan-abgleich.md 4.4, 5, 6)."""

import json
import os
from dataclasses import asdict
from pathlib import Path
from typing import Any

import pandas as pd
import psycopg
from psycopg.types.json import Jsonb

from pipeline.evaluation.analyses.source_comparison.boot import BootResult
from pipeline.evaluation.analyses.source_comparison.pending import PendingBoot

_INSERT_OK_SQL = """
INSERT INTO source_comparisons (
    comparison_id, device_id, boot_id, import_ids, analysis_version, pipeline_version,
    params, status, card_basis, detail_path
) VALUES (
    %(comparison_id)s, %(device_id)s, %(boot_id)s, %(import_ids)s, %(analysis_version)s,
    %(pipeline_version)s, %(params)s, 'ok', %(card_basis)s, %(detail_path)s
)
ON CONFLICT (device_id, boot_id, analysis_version, import_ids) WHERE status = 'ok'
DO NOTHING
"""

_INSERT_ERROR_SQL = """
INSERT INTO source_comparisons (
    comparison_id, device_id, boot_id, import_ids, analysis_version, pipeline_version,
    params, status, error
) VALUES (
    nextval('source_comparisons_id_seq'), %(device_id)s, %(boot_id)s, %(import_ids)s,
    %(analysis_version)s, %(pipeline_version)s, %(params)s, 'error', %(error)s
)
"""

_INSERT_TABLE_SQL = """
INSERT INTO source_comparison_tables (
    comparison_id, table_name, run_id, n_both, n_mqtt_only_expected,
    n_mqtt_only_uncertain, n_mqtt_only_no_card, n_sd_only, n_sd_only_no_card, n_differing,
    differing_columns, n_data, n_missing_both, n_beyond_n_data
) VALUES (
    %(comparison_id)s, %(table_name)s, %(run_id)s, %(n_both)s, %(n_mqtt_only_expected)s,
    %(n_mqtt_only_uncertain)s, %(n_mqtt_only_no_card)s, %(n_sd_only)s,
    %(n_sd_only_no_card)s, %(n_differing)s, %(differing_columns)s, %(n_data)s,
    %(n_missing_both)s, %(n_beyond_n_data)s
)
"""


def next_comparison_id(conn: psycopg.Connection) -> int:
    """Kennung vor dem Schreiben der Parquet-Datei, damit ihr Name sie trägt (4.4)."""
    row = conn.execute("SELECT nextval('source_comparisons_id_seq')").fetchone()
    assert row is not None  # noqa: S101 (nextval liefert immer eine Zeile)
    return int(row[0])


def detail_path(subdir: str, device_id: str, boot_id: int, comparison_id: int) -> Path:
    """Pfad relativ zu ``data/exports/`` (Vorschlag aus ADR 0013, D)."""
    return Path(subdir) / device_id / f"boot_{boot_id}" / f"{comparison_id}.parquet"


def write_details(details: pd.DataFrame, export_root: Path, relative: Path) -> None:
    """Parquet erst unter temporärem Namen, fsync, dann atomar umbenennen und
    schreibgeschützt setzen. Scheitert danach die DB, bleibt die Datei verwaist (4.4)."""
    target = export_root / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(".parquet.part")
    details.to_parquet(tmp, index=False)
    with tmp.open("rb") as fp:
        os.fsync(fp.fileno())
    tmp.replace(target)
    target.chmod(0o444)


def _params(params: dict[str, Any]) -> Jsonb:
    return Jsonb(json.loads(json.dumps(params)))


def save_ok(
    conn: psycopg.Connection,
    *,
    comparison_id: int,
    boot: PendingBoot,
    result: BootResult,
    analysis_version: str,
    pipeline_version: str,
    params: dict[str, Any],
    relative_path: Path | None,
) -> bool:
    """Zusammenfassung in einer Transaktion. ``False``, wenn es für diesen Datenstand
    schon ein gültiges Ergebnis gibt (dann wird nichts geschrieben)."""
    with conn.transaction():
        cur = conn.execute(
            _INSERT_OK_SQL,
            {
                "comparison_id": comparison_id,
                "device_id": boot.device_id,
                "boot_id": boot.boot_id,
                "import_ids": list(boot.import_ids),
                "analysis_version": analysis_version,
                "pipeline_version": pipeline_version,
                "params": _params(params),
                "card_basis": result.card_basis,
                "detail_path": None
                if relative_path is None
                else relative_path.as_posix(),
            },
        )
        if cur.rowcount == 0:
            return False
        with conn.cursor() as table_cur:
            table_cur.executemany(
                _INSERT_TABLE_SQL,
                [
                    asdict(t)
                    | {
                        "comparison_id": comparison_id,
                        "differing_columns": Jsonb(t.differing_columns),
                    }
                    for t in result.tables
                ],
            )
    return True


def save_error(
    conn: psycopg.Connection,
    *,
    boot: PendingBoot,
    analysis_version: str,
    pipeline_version: str,
    params: dict[str, Any],
    error: str,
) -> None:
    conn.execute(
        _INSERT_ERROR_SQL,
        {
            "device_id": boot.device_id,
            "boot_id": boot.boot_id,
            "import_ids": list(boot.import_ids),
            "analysis_version": analysis_version,
            "pipeline_version": pipeline_version,
            "params": _params(params),
            "error": error,
        },
    )
