"""Abgleich eines Boots ohne DB (plan-abgleich.md 4.3, 5, 6, 9)."""

import json
from datetime import UTC, datetime, timedelta

import pandas as pd

from pipeline.evaluation.analyses.source_comparison.boot import (
    DETAIL_COLUMNS,
    DIFFERING,
    MISSING_BOTH,
    BootData,
    compare_boot,
)
from pipeline.evaluation.analyses.source_comparison.card import (
    BASIS_SD_STATE,
    BASIS_SEQ_RANGE,
)

T0 = datetime(2026, 12, 2, 11, 0, tzinfo=UTC)


def frame(columns: list[str], records: list[tuple]) -> pd.DataFrame:
    return pd.DataFrame(records, columns=columns)


def common(source: str, up: int) -> dict:
    return {
        "source": source,
        "uptime_ms": up,
        "ts_device": T0 + timedelta(milliseconds=up),
        "ts_received": T0
        + timedelta(milliseconds=up + (2000 if source == "mqtt" else 10**7)),
    }


def tele(seq: int, up: int, state: str, sources=("mqtt", "sd")) -> list[dict]:
    return [
        {"seq": seq, "sd_state": state, "run_id": None, **common(s, up)} for s in sources
    ]


def measurement(
    run: int, seq: int, up: int, t: float = 21.0, sources=("mqtt", "sd")
) -> list[dict]:
    return [{"run_id": run, "seq": seq, "dht22_t_c": t, **common(s, up)} for s in sources]


def empty(*key: str) -> pd.DataFrame:
    return pd.DataFrame(columns=["source", *key, "uptime_ms", "ts_device", "ts_received"])


def boot_data(
    tele_rows: list[dict], meas_rows: list[dict], n_data: int | None
) -> BootData:
    tables = {
        "telemetry": pd.DataFrame(tele_rows),
        "measurements": pd.DataFrame(meas_rows) if meas_rows else empty("run_id", "seq"),
        "tcs_captures": empty("run_id", "seq", "capture_idx"),
        "logs": empty("seq"),
        "errors": empty("seq"),
        "command_acks": empty("seq"),
        "runs": pd.DataFrame(columns=["source", "seq", "uptime_ms"]),
        "boots": frame(
            ["source", "seq", "uptime_ms"], [("mqtt", 0, 100), ("sd", 0, 100)]
        ),
    }
    runs = pd.DataFrame({"run_id": [5], "n_data": pd.array([n_data], dtype="Int64")})
    return BootData("e6614103e7a1b2c3", 34, tables, runs)


def summary(result, table: str, run_id: int | None = None):
    (match,) = [t for t in result.tables if t.table_name == table and t.run_id == run_id]
    return match


def test_verlust_auf_karte_und_kartenentnahme():
    # Karte steckt bis 120 s, ab 180 s fehlt sie (gezogen).
    tele_rows = [
        *tele(0, 60_000, "CONNECTED"),
        *tele(1, 120_000, "CONNECTED"),
        *tele(2, 180_000, "DISCONNECTED", sources=("mqtt",)),
        *tele(3, 240_000, "DISCONNECTED", sources=("mqtt",)),
    ]
    meas = [
        *measurement(5, 0, 70_000),
        *measurement(5, 1, 90_000, sources=("mqtt",)),  # verloren auf der Karte
        *measurement(5, 2, 150_000, sources=("mqtt",)),  # Übergang
        *measurement(5, 3, 200_000, sources=("mqtt",)),  # Karte fehlte
        *measurement(5, 5, 100_000, sources=("sd",)),  # nur SD
    ]
    result = compare_boot(boot_data(tele_rows, meas, n_data=7))
    assert result.card_basis == BASIS_SD_STATE

    m = summary(result, "measurements", 5)
    assert (
        m.n_both,
        m.n_mqtt_only_expected,
        m.n_mqtt_only_uncertain,
        m.n_mqtt_only_no_card,
    ) == (
        1,
        1,
        1,
        1,
    )
    assert m.n_sd_only == 1
    # Sollbereich 0 … 6: seq 4 und 6 fehlen auf beiden Wegen.
    assert (m.n_data, m.n_missing_both, m.n_beyond_n_data) == (7, 2, 0)

    t = summary(result, "telemetry")
    assert (t.n_both, t.n_mqtt_only_no_card) == (2, 2)
    assert summary(result, "boots").n_both == 1

    detail = result.details
    assert list(detail.columns) == list(DETAIL_COLUMNS)
    missing = detail[detail["side"] == MISSING_BOTH]
    assert missing["seq"].tolist() == [4, 6]
    assert missing["card"].isna().all()
    lost = detail[(detail["table_name"] == "measurements") & (detail["seq"] == 1)].iloc[0]
    assert lost["card"] == "expected"
    assert lost["sd"] is None
    assert json.loads(lost["mqtt"])["dht22_t_c"] == 21.0


def test_abweichende_werte():
    tele_rows = tele(0, 60_000, "CONNECTED")
    meas = [
        *measurement(5, 0, 70_000, sources=("mqtt",)),
        *measurement(5, 0, 70_000, 22.5, ("sd",)),
    ]
    result = compare_boot(boot_data(tele_rows, meas, n_data=None))
    m = summary(result, "measurements", 5)
    assert (m.n_both, m.n_differing, m.differing_columns) == (1, 1, {"dht22_t_c": 1})
    assert m.n_data is None
    (row,) = result.details.to_dict("records")
    assert row["side"] == DIFFERING
    assert row["columns"] == ["dht22_t_c"]
    assert json.loads(str(row["sd"]))["dht22_t_c"] == 22.5


def test_rueckfall_ohne_telemetrie():
    meas = [
        *measurement(5, 0, 1000, sources=("mqtt",)),
        *measurement(5, 1, 2000),
        *measurement(5, 2, 3000, sources=("mqtt",)),
        *measurement(5, 3, 4000),
        *measurement(5, 4, 5000, sources=("mqtt",)),
    ]
    tele_empty = pd.DataFrame(
        columns=[
            "seq",
            "sd_state",
            "run_id",
            "source",
            "uptime_ms",
            "ts_device",
            "ts_received",
        ]
    )
    data = boot_data([], meas, n_data=None)
    data.tables["telemetry"] = tele_empty
    result = compare_boot(data)
    assert result.card_basis == BASIS_SEQ_RANGE
    m = summary(result, "measurements", 5)
    # SD-Bereich 1 … 3: seq 2 erwartet, 0 und 4 außerhalb.
    assert (m.n_mqtt_only_expected, m.n_mqtt_only_no_card) == (1, 2)


def test_run_ohne_datensaetze_hat_zeile():
    result = compare_boot(boot_data(tele(0, 60_000, "CONNECTED"), [], n_data=3))
    m = summary(result, "measurements", 5)
    assert (m.n_both, m.n_missing_both) == (0, 3)
    assert summary(result, "tcs_captures", 5).n_both == 0


def test_nichts_abweichend_keine_details():
    result = compare_boot(
        boot_data(tele(0, 60_000, "CONNECTED"), measurement(5, 0, 70_000), 1)
    )
    assert result.details.empty
    assert list(result.details.columns) == list(DETAIL_COLUMNS)
