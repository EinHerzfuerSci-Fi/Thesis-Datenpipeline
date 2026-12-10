"""Paaren und Wertevergleich (plan-abgleich.md 4.3, 9)."""

import pandas as pd
import pytest

from pipeline.evaluation.analyses.source_comparison.compare import (
    BOTH,
    MQTT_ONLY,
    SD_ONLY,
    DuplicateKey,
    differences,
    pair,
    value_columns,
)


def rows(*records: tuple[str, int, float | None, str]) -> pd.DataFrame:
    return pd.DataFrame(records, columns=["source", "seq", "value", "ts_received"])


def test_seiten():
    merged = pair(
        rows(
            ("mqtt", 0, 1.0, "a"),
            ("sd", 0, 1.0, "b"),
            ("mqtt", 1, 2.0, "a"),
            ("sd", 2, 3.0, "b"),
        ),
        ["seq"],
    )
    assert dict(zip(merged["seq"], merged["side"], strict=True)) == {
        0: BOTH,
        1: MQTT_ONLY,
        2: SD_ONLY,
    }


def test_transport_spalten_nicht_verglichen():
    merged = pair(rows(("mqtt", 0, 1.0, "a"), ("sd", 0, 1.0, "b")), ["seq"])
    assert value_columns(merged) == ["value"]
    assert not differences(merged).any().any()


def test_abweichung_und_leere_werte():
    merged = pair(
        rows(
            ("mqtt", 0, 1.0, "a"),
            ("sd", 0, 1.5, "a"),
            ("mqtt", 1, None, "a"),
            ("sd", 1, None, "a"),
            ("mqtt", 2, None, "a"),
            ("sd", 2, 2.0, "a"),
        ),
        ["seq"],
    )
    diff = differences(merged)
    by_seq = dict(zip(merged.loc[diff.index, "seq"], diff["value"], strict=True))
    assert by_seq == {0: True, 1: False, 2: True}


def test_json_werte_vergleichbar():
    frame = pd.DataFrame(
        [
            ("mqtt", 0, {"a": 1}),
            ("sd", 0, {"a": 1}),
            ("mqtt", 1, {"a": 1}),
            ("sd", 1, {"a": 2}),
        ],
        columns=["source", "seq", "context"],
    )
    diff = differences(pair(frame, ["seq"]))
    assert diff["context"].tolist() == [False, True]


def test_doppelter_schluessel():
    with pytest.raises(DuplicateKey):
        pair(rows(("mqtt", 0, 1.0, "a"), ("mqtt", 0, 2.0, "a")), ["seq"])


def test_leer():
    merged = pair(rows(), ["seq"])
    assert merged.empty
    assert differences(merged).empty
