"""Abgleich eines Boots ohne DB: aus den geladenen Zeilen die Zahlen je Tabelle (und
Messreihe) und die Detailzeilen (ADR 0013, C3, D; Plan 4.3, 5, 6)."""

import json
from collections import Counter
from dataclasses import dataclass, field
from typing import Any

import pandas as pd

from pipeline.evaluation.analyses.source_comparison import card
from pipeline.evaluation.analyses.source_comparison.compare import (
    BOTH,
    MQTT_ONLY,
    SD_ONLY,
    TABLES,
    TableSpec,
    differences,
    pair,
)

DIFFERING = "differing"
MISSING_BOTH = "missing_both"

DETAIL_COLUMNS = (
    "table_name",
    "run_id",
    "seq",
    "capture_idx",
    "side",
    "card",
    "uptime_ms",
    "ts_device",
    "columns",
    "mqtt",
    "sd",
)


@dataclass(frozen=True)
class BootData:
    """Alles, was der Abgleich eines Boots aus der Rohdaten-DB braucht.

    ``tables``: je Tabelle aus ``TABLES`` die Zeilen beider Quellen (Spalte ``source``,
    Schlüssel, ``uptime_ms``; bei ``runs``/``boots`` nur diese). ``runs``: ``run_id`` und
    ``n_data`` der Messreihen des Boots.
    """

    device_id: str
    boot_id: int
    tables: dict[str, pd.DataFrame]
    runs: pd.DataFrame


@dataclass
class TableSummary:
    table_name: str
    run_id: int | None
    n_both: int = 0
    n_mqtt_only_expected: int = 0
    n_mqtt_only_uncertain: int = 0
    n_mqtt_only_no_card: int = 0
    n_sd_only: int = 0
    n_sd_only_no_card: int = 0
    n_differing: int = 0
    differing_columns: dict[str, int] = field(default_factory=dict)
    n_data: int | None = None
    n_missing_both: int | None = None
    n_beyond_n_data: int | None = None


@dataclass(frozen=True)
class BootResult:
    card_basis: str
    tables: list[TableSummary]
    details: pd.DataFrame


def compare_boot(data: BootData) -> BootResult:
    snaps = card.snapshots(
        data.tables["telemetry"][["seq", "source", "uptime_ms", "sd_state"]]
    )
    basis = card.BASIS_SD_STATE if not snaps.empty else card.BASIS_SEQ_RANGE
    summaries: list[TableSummary] = []
    details: list[pd.DataFrame] = []
    for spec in TABLES:
        table_summaries, table_details = _compare_table(spec, data, snaps)
        summaries.extend(table_summaries)
        details.append(table_details)
    frames = [d for d in details if not d.empty]
    detail = pd.concat(frames, ignore_index=True) if frames else _empty_details()
    return BootResult(basis, summaries, detail)


def _compare_table(
    spec: TableSpec, data: BootData, snaps: pd.DataFrame
) -> tuple[list[TableSummary], pd.DataFrame]:
    merged = pair(data.tables[spec.name], spec.key)
    uptime = merged["uptime_ms_mqtt"].combine_first(merged["uptime_ms_sd"])
    cards = _cards(spec, merged, uptime, snaps)
    diffs = (
        differences(merged)
        if spec.compare_values
        else pd.DataFrame(index=merged.index[:0])
    )
    differing = diffs.any(axis=1).reindex(merged.index, fill_value=False).astype(bool)

    if spec.run_scope:
        run_ids = sorted(
            set(data.runs["run_id"].astype(int)) | set(merged["run_id"].astype(int))
        )
        scopes: list[int | None] = list(run_ids)
    else:
        scopes = [None]

    n_data = _n_data(data.runs) if spec.name == "measurements" else {}
    summaries = []
    missing_rows = []
    for scope in scopes:
        mask = (
            merged["run_id"] == scope
            if scope is not None
            else pd.Series(True, index=merged.index)
        )
        summary = _summary(
            spec.name,
            scope,
            merged[mask],
            cards[mask],
            diffs.loc[diffs.index.intersection(merged.index[mask])],
        )
        if scope is not None and scope in n_data:
            present = set(merged.loc[mask, "seq"].astype(int))
            target = n_data[scope]
            missing = [s for s in range(target) if s not in present]
            summary.n_data = target
            summary.n_missing_both = len(missing)
            summary.n_beyond_n_data = sum(1 for s in present if s >= target)
            missing_rows.extend((scope, s) for s in missing)
        summaries.append(summary)

    detail = _details(spec, merged, cards, diffs, differing, uptime)
    if missing_rows:
        missing = pd.DataFrame(
            {
                "table_name": spec.name,
                "run_id": [r for r, _ in missing_rows],
                "seq": [s for _, s in missing_rows],
                "side": MISSING_BOTH,
            }
        )
        detail = pd.concat(
            [d for d in (detail, missing) if not d.empty], ignore_index=True
        )
    return summaries, _typed_details(detail)


def _cards(
    spec: TableSpec, merged: pd.DataFrame, uptime: pd.Series, snaps: pd.DataFrame
) -> pd.Series:
    if not snaps.empty:
        return card.classify(uptime, snaps)
    on_sd = merged["side"] != MQTT_ONLY
    if not spec.run_scope:
        return card.by_seq_range(merged["seq"], merged.loc[on_sd, "seq"])
    result = pd.Series(index=merged.index, dtype=object)
    for _, group in merged.groupby("run_id"):
        sd_seq = group.loc[on_sd[group.index], "seq"]
        result[group.index] = card.by_seq_range(group["seq"], sd_seq)
    return result


def _n_data(runs: pd.DataFrame) -> dict[int, int]:
    known = runs.dropna(subset=["n_data"])
    return {int(r): int(n) for r, n in zip(known["run_id"], known["n_data"], strict=True)}


def _summary(
    table: str,
    run_id: int | None,
    merged: pd.DataFrame,
    cards: pd.Series,
    diffs: pd.DataFrame,
) -> TableSummary:
    side = merged["side"]
    mqtt_only = cards[side == MQTT_ONLY]
    sd_only = cards[side == SD_ONLY]
    per_column = diffs.sum()
    differing_rows = diffs.any(axis=1) if not diffs.empty else pd.Series(dtype=bool)
    return TableSummary(
        table_name=table,
        run_id=run_id,
        n_both=int((side == BOTH).sum()),
        n_mqtt_only_expected=int((mqtt_only == card.EXPECTED).sum()),
        n_mqtt_only_uncertain=int((mqtt_only == card.UNCERTAIN).sum()),
        n_mqtt_only_no_card=int((mqtt_only == card.NO_CARD).sum()),
        n_sd_only=len(sd_only),
        n_sd_only_no_card=int((sd_only == card.NO_CARD).sum()),
        n_differing=int(differing_rows.sum()),
        differing_columns={str(c): int(n) for c, n in per_column.items() if n > 0},
    )


def _details(
    spec: TableSpec,
    merged: pd.DataFrame,
    cards: pd.Series,
    diffs: pd.DataFrame,
    differing: pd.Series,
    uptime: pd.Series,
) -> pd.DataFrame:
    keep = (merged["side"] != BOTH) | differing
    if not keep.any():
        return _empty_details()
    rows = merged[keep]
    side = rows["side"].where(rows["side"] != BOTH, DIFFERING)
    columns = [
        sorted(diffs.columns[diffs.loc[i]].tolist()) if i in diffs.index else []
        for i in rows.index
    ]
    mqtt = _json_values(rows, "_mqtt", spec)
    sd = _json_values(rows, "_sd", spec)
    ts_device = (
        rows["ts_device_mqtt"].combine_first(rows["ts_device_sd"])
        if "ts_device_mqtt" in rows
        else pd.Series(pd.NaT, index=rows.index)
    )
    return pd.DataFrame(
        {
            "table_name": spec.name,
            "run_id": rows["run_id"] if "run_id" in spec.key else None,
            "seq": rows["seq"],
            "capture_idx": rows["capture_idx"] if "capture_idx" in spec.key else None,
            "side": side,
            "card": cards[keep],
            "uptime_ms": uptime[keep],
            "ts_device": ts_device,
            "columns": columns,
            "mqtt": [
                m if s != SD_ONLY else None
                for m, s in zip(mqtt, rows["side"], strict=True)
            ],
            "sd": [
                v if s != MQTT_ONLY else None
                for v, s in zip(sd, rows["side"], strict=True)
            ],
        },
        index=rows.index,
    )


def _json_values(rows: pd.DataFrame, suffix: str, spec: TableSpec) -> list[str]:
    """Werte einer Kopie je Zeile als JSON-Text (Spalten je Tabelle verschieden)."""
    names = [c for c in rows.columns if c.endswith(suffix)]
    part = rows[[*spec.key, *names]].rename(columns=lambda c: c.removesuffix(suffix))
    records: list[dict[str, Any]] = json.loads(
        part.to_json(
            orient="records", date_format="iso", date_unit="ms", default_handler=str
        )
    )
    return [json.dumps(r, ensure_ascii=False, sort_keys=True) for r in records]


def _empty_details() -> pd.DataFrame:
    return _typed_details(pd.DataFrame({c: [] for c in DETAIL_COLUMNS}))


def _typed_details(detail: pd.DataFrame) -> pd.DataFrame:
    detail = detail.reindex(columns=list(DETAIL_COLUMNS))
    for column in ("run_id", "seq", "capture_idx", "uptime_ms"):
        detail[column] = pd.to_numeric(detail[column]).astype("Int64")
    detail["ts_device"] = pd.to_datetime(detail["ts_device"], utc=True)
    detail["columns"] = [c if isinstance(c, list) else [] for c in detail["columns"]]
    for column in ("table_name", "side", "card", "mqtt", "sd"):
        detail[column] = detail[column].astype(object).where(detail[column].notna(), None)
    return detail.reset_index(drop=True)


def counts(result: BootResult) -> Counter[str]:
    """Summen über alle Tabellen, für Logs."""
    total: Counter[str] = Counter()
    for t in result.tables:
        total["both"] += t.n_both
        total["mqtt_only_expected"] += t.n_mqtt_only_expected
        total["mqtt_only_uncertain"] += t.n_mqtt_only_uncertain
        total["mqtt_only_no_card"] += t.n_mqtt_only_no_card
        total["sd_only"] += t.n_sd_only
        total["differing"] += t.n_differing
        total["missing_both"] += t.n_missing_both or 0
    return total
