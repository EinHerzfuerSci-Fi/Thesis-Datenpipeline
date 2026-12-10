"""Müsste ein Datensatz auf der Karte sein? Einstufung je Datensatz (ADR 0013, C3).

Jeder Datensatz eines Boots bekommt über ``uptime_ms`` den Telemetrie-Snapshot direkt
davor und direkt danach (``uptime_ms`` ist je Boot monoton und für jeden Typ exakt):

- beide ``CONNECTED`` → ``expected``; beide ``DISCONNECTED`` → ``no_card``
- verschieden oder einer ``DEGRADED`` → ``uncertain``
- nur einer vorhanden (vor dem ersten, nach dem letzten Snapshot): sein Zustand

Ohne Telemetrie im Boot gilt der Rückfall ``by_seq_range``: innerhalb von kleinster bis
größter SD-``seq`` des Scopes ``expected``, sonst ``no_card``.
"""

import numpy as np
import pandas as pd

EXPECTED = "expected"
UNCERTAIN = "uncertain"
NO_CARD = "no_card"

CONNECTED = "CONNECTED"
DISCONNECTED = "DISCONNECTED"

BASIS_SD_STATE = "sd_state"
BASIS_SEQ_RANGE = "seq_range"


def snapshots(telemetry: pd.DataFrame) -> pd.DataFrame:
    """Snapshots des Boots aus ``telemetry`` (Spalten ``seq``, ``source``, ``uptime_ms``,
    ``sd_state``), je ``seq`` einmal; liegen beide Kopien vor, gilt die MQTT-Kopie.
    Sortiert nach ``uptime_ms``."""
    if telemetry.empty:
        return pd.DataFrame(
            {"uptime_ms": pd.Series(dtype="int64"), "sd_state": pd.Series(dtype=object)}
        )
    ordered = telemetry.assign(_mqtt_first=telemetry["source"] != "mqtt").sort_values(
        ["seq", "_mqtt_first"]
    )
    unique = ordered.drop_duplicates("seq")
    result = unique[["uptime_ms", "sd_state"]].astype({"uptime_ms": "int64"})
    return (
        result.sort_values("uptime_ms")
        .drop_duplicates("uptime_ms", keep="last")
        .reset_index(drop=True)
    )


def _single(states: pd.Series) -> pd.Series:
    return states.map({CONNECTED: EXPECTED, DISCONNECTED: NO_CARD}).fillna(UNCERTAIN)


def classify(uptime_ms: pd.Series, snaps: pd.DataFrame) -> pd.Series:
    """Einstufung je Datensatz; ``snaps`` aus ``snapshots()``, nicht leer. Gleicher Index
    wie ``uptime_ms``."""
    if snaps.empty:
        msg = "classify braucht mindestens einen Snapshot; ohne gilt by_seq_range"
        raise ValueError(msg)
    if uptime_ms.empty:
        return pd.Series(index=uptime_ms.index, dtype=object)
    frame = pd.DataFrame(
        {
            "uptime_ms": uptime_ms.astype("int64").to_numpy(),
            "_pos": np.arange(len(uptime_ms)),
        }
    ).sort_values("uptime_ms", kind="stable")
    before = pd.merge_asof(
        frame,
        snaps.rename(columns={"sd_state": "before"}),
        on="uptime_ms",
        direction="backward",
    )
    after = pd.merge_asof(
        frame,
        snaps.rename(columns={"sd_state": "after"}),
        on="uptime_ms",
        direction="forward",
    )
    b, a = before["before"], after["after"]
    result = np.select(
        [
            b.isna(),
            a.isna(),
            (b == CONNECTED) & (a == CONNECTED),
            (b == DISCONNECTED) & (a == DISCONNECTED),
        ],
        [_single(a), _single(b), EXPECTED, NO_CARD],
        default=UNCERTAIN,
    )
    ordered = pd.Series(
        result, index=before["_pos"].to_numpy(), dtype=object
    ).sort_index()
    return pd.Series(ordered.to_numpy(), index=uptime_ms.index, dtype=object)


def by_seq_range(seq: pd.Series, sd_seq: pd.Series) -> pd.Series:
    """Rückfall ohne Telemetrie: innerhalb der SD-``seq`` des Scopes ``expected``."""
    if sd_seq.empty:
        return pd.Series(NO_CARD, index=seq.index, dtype=object)
    inside = seq.between(sd_seq.min(), sd_seq.max())
    return pd.Series(np.where(inside, EXPECTED, NO_CARD), index=seq.index, dtype=object)
