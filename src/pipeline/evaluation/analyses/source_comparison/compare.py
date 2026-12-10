"""MQTT- und SD-Kopie nebeneinander und Wertevergleich, ohne DB (ADR 0013, E).

Übernommen aus ``notebooks/mqtt_sd_vergleich.ipynb`` (Zelle 10): ein Outer-Join je
Tabelle über den Schlüssel, ``side`` sagt, wo ein Datensatz vorliegt; verglichen werden
alle Spalten außer denen, die sich zwischen den Wegen immer unterscheiden.
"""

from collections.abc import Sequence
from dataclasses import dataclass

import pandas as pd

BOTH = "both"
MQTT_ONLY = "mqtt_only"
SD_ONLY = "sd_only"
_SIDES = {"both": BOTH, "left_only": MQTT_ONLY, "right_only": SD_ONLY}

# Dürfen sich zwischen den Wegen unterscheiden (Notebook: TRANSPORT).
TRANSPORT = frozenset({"source", "ts_received"})


@dataclass(frozen=True)
class TableSpec:
    """Eine verglichene Tabelle. ``key`` ohne ``device_id`` und ``boot_id``, die für einen
    Boot fest sind; ``run_scope``: Zahlen je Messreihe, ``seq`` zählt je Run."""

    name: str
    key: tuple[str, ...]
    run_scope: bool = False
    compare_values: bool = True


# Werte und Vorhandensein (E).
DATA_TABLES = (
    TableSpec("measurements", ("run_id", "seq"), run_scope=True),
    TableSpec("tcs_captures", ("run_id", "seq", "capture_idx"), run_scope=True),
    TableSpec("telemetry", ("seq",)),
    TableSpec("logs", ("seq",)),
    TableSpec("errors", ("seq",)),
    TableSpec("command_acks", ("seq",)),
)
# Nur Vorhandensein: Die zweite Quelle wird superseded und nicht geschrieben (ADR 0009).
PRESENCE_TABLES = (
    TableSpec("runs", ("seq",), compare_values=False),
    TableSpec("boots", ("seq",), compare_values=False),
)
TABLES = DATA_TABLES + PRESENCE_TABLES


class DuplicateKey(ValueError):
    """Ein Schlüssel kommt je Quelle mehrfach vor; die Unique-Keys schließen das aus."""


def pair(rows: pd.DataFrame, key: Sequence[str]) -> pd.DataFrame:
    """Beide Wege nebeneinander, eine Zeile je Datensatz.

    ``rows`` hat die Spalte ``source`` (``mqtt``/``sd``) und den Schlüssel. Ergebnis: der
    Schlüssel, je übrige Spalte ``<spalte>_mqtt`` und ``<spalte>_sd``, dazu ``side``.
    """
    key = list(key)
    for source, group in rows.groupby("source"):
        if group.duplicated(key).any():
            msg = f"{source}: Schlüssel {key} nicht eindeutig"
            raise DuplicateKey(msg)
    mqtt, sd = (
        rows[rows["source"] == s].drop(columns="source").reset_index(drop=True)
        for s in ("mqtt", "sd")
    )
    merged = mqtt.merge(
        sd, on=key, how="outer", suffixes=("_mqtt", "_sd"), indicator="side"
    )
    merged["side"] = merged["side"].astype(str).map(_SIDES)
    return merged.reset_index(drop=True)


def value_columns(merged: pd.DataFrame) -> list[str]:
    """Spalten mit Werten beider Wege, ohne ``TRANSPORT``."""
    names = [c.removesuffix("_mqtt") for c in merged.columns if c.endswith("_mqtt")]
    return [c for c in names if c not in TRANSPORT]


def values_equal(a: pd.Series, b: pd.Series) -> pd.Series:
    """Elementweise gleich; zwei leere Werte gelten als gleich."""
    same = (a == b).astype("boolean").fillna(False).astype(bool)
    return same | (a.isna() & b.isna())


def differences(merged: pd.DataFrame) -> pd.DataFrame:
    """Je Datensatz auf beiden Wegen und Spalte: ``True``, wo die Werte abweichen."""
    both = merged[merged["side"] == BOTH]
    return pd.DataFrame(
        {
            c: ~values_equal(both[f"{c}_mqtt"], both[f"{c}_sd"])
            for c in value_columns(merged)
        },
        index=both.index,
        dtype=bool,
    )
