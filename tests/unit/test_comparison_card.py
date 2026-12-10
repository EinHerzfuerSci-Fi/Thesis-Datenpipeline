"""Einstufung über uptime_ms und sd_state (ADR 0013 C3; plan-abgleich.md 9)."""

import pandas as pd
import pytest

from pipeline.evaluation.analyses.source_comparison.card import (
    EXPECTED,
    NO_CARD,
    UNCERTAIN,
    by_seq_range,
    classify,
    snapshots,
)


def snaps(*points: tuple[int, str]) -> pd.DataFrame:
    tele = pd.DataFrame(
        [(i, "mqtt", up, state) for i, (up, state) in enumerate(points)],
        columns=["seq", "source", "uptime_ms", "sd_state"],
    )
    return snapshots(tele)


def run(snapshot: pd.DataFrame, *uptimes: int) -> list[str]:
    return classify(pd.Series(uptimes, dtype="int64"), snapshot).tolist()


def test_zwischen_zwei_connected():
    s = snaps((60_000, "CONNECTED"), (120_000, "CONNECTED"))
    assert run(s, 90_000) == [EXPECTED]


def test_wechsel_ist_unsicher():
    s = snaps((60_000, "CONNECTED"), (120_000, "DISCONNECTED"), (180_000, "DISCONNECTED"))
    assert run(s, 90_000, 150_000) == [UNCERTAIN, NO_CARD]


def test_degraded_unsicher():
    s = snaps((60_000, "CONNECTED"), (120_000, "DEGRADED"))
    assert run(s, 90_000, 130_000) == [UNCERTAIN, UNCERTAIN]


def test_vor_dem_ersten_und_nach_dem_letzten():
    s = snaps((60_000, "CONNECTED"), (120_000, "DISCONNECTED"))
    # Boot-Anfang (U1): Zustand des ersten Snapshots; nach dem letzten: dessen Zustand.
    assert run(s, 0, 200_000) == [EXPECTED, NO_CARD]


def test_karte_erst_im_boot_gesteckt():
    s = snaps((60_000, "DISCONNECTED"), (120_000, "CONNECTED"), (180_000, "CONNECTED"))
    assert run(s, 10_000, 90_000, 150_000) == [NO_CARD, UNCERTAIN, EXPECTED]


def test_snapshot_selbst():
    s = snaps((60_000, "CONNECTED"), (120_000, "DISCONNECTED"))
    assert run(s, 60_000, 120_000) == [EXPECTED, NO_CARD]


def test_reihenfolge_und_index_bleiben():
    s = snaps((60_000, "CONNECTED"), (120_000, "DISCONNECTED"))
    uptime = pd.Series([200_000, 0, 90_000], index=[7, 3, 5], dtype="int64")
    result = classify(uptime, s)
    assert result.index.tolist() == [7, 3, 5]
    assert result.tolist() == [NO_CARD, EXPECTED, UNCERTAIN]


def test_mqtt_kopie_gilt():
    tele = pd.DataFrame(
        [(0, "sd", 60_000, "CONNECTED"), (0, "mqtt", 60_000, "DISCONNECTED")],
        columns=["seq", "source", "uptime_ms", "sd_state"],
    )
    assert snapshots(tele)["sd_state"].tolist() == ["DISCONNECTED"]


def test_ohne_snapshots():
    empty = snapshots(pd.DataFrame(columns=["seq", "source", "uptime_ms", "sd_state"]))
    assert empty.empty
    with pytest.raises(ValueError, match="by_seq_range"):
        classify(pd.Series([1], dtype="int64"), empty)


def test_rueckfall_seq_bereich():
    seq = pd.Series([0, 3, 5, 9])
    assert by_seq_range(seq, pd.Series([2, 5])).tolist() == [
        NO_CARD,
        EXPECTED,
        EXPECTED,
        NO_CARD,
    ]
    assert by_seq_range(seq, pd.Series([], dtype="int64")).tolist() == [NO_CARD] * 4
