"""Abgleich MQTT ↔ SD gegen beide DBs (plan-abgleich.md 9).

Ein Boot aus ``happy_path`` mit eigener Telemetrie: Die Karte steckt bis ``up`` = 20 s,
ab 28 s fehlt sie (gezogen). Die MQTT-Kopie verliert eine Messung, die SD-Kopie eine
Messung vor dem Ziehen und alles danach; eine Messung fehlt auf beiden Wegen.
"""

import json
import os
import subprocess
import sys
from datetime import timedelta
from pathlib import Path

import pandas as pd
import psycopg
import pytest
from containers import REPO, RawDb, ResultsDb, free_port
from landing import IMPORTED, close, land_file, land_mqtt, pico_lines, process
from services import launch, wait_until

from pipeline.evaluation.analyses.source_comparison import ANALYSIS_VERSION, cycle
from pipeline.evaluation.analyses.source_comparison.cycle import run_cycle

pytestmark = pytest.mark.integration

PULLED_UP_S = 28.0
LAST_CONNECTED_UP_S = 20.0
LOST_ON_CARD = 3  # data seq, vor dem Ziehen
LOST_ON_MQTT = 5  # data seq
LOST_BOTH = 29  # data seq, Sollbereich 0 … n_data - 1
TELE = [
    (1.0, "CONNECTED"),
    (LAST_CONNECTED_UP_S, "CONNECTED"),
    (PULLED_UP_S, "DISCONNECTED"),
]


def records() -> list[dict]:
    recs = [json.loads(line) for line in pico_lines()]
    template = next(r for r in recs if r["k"] == "tele")
    recs = [r for r in recs if r["k"] != "tele"]
    for seq, (up, state) in enumerate(TELE):
        recs.append(template | {"seq": seq, "up": up, "sd": {"state": state}})
    recs.append(
        template | {"seq": len(TELE), "up": 40.0, "sd": {"state": "DISCONNECTED"}}
    )
    return sorted(recs, key=lambda r: r["up"])


def is_data(r: dict, seq: int) -> bool:
    return r["k"] == "data" and r["seq"] == seq


def mqtt_lines(recs: list[dict]) -> list[str]:
    keep = [r for r in recs if not is_data(r, LOST_ON_MQTT) and not is_data(r, LOST_BOTH)]
    return [json.dumps(r) for r in keep]


def sd_lines(recs: list[dict], until_up: float = LAST_CONNECTED_UP_S) -> list[str]:
    keep = [
        r
        for r in recs
        if r["up"] <= until_up
        and not is_data(r, LOST_ON_CARD)
        and not is_data(r, LOST_BOTH)
    ]
    return [json.dumps(r) for r in keep]


def prepare(raw_db: RawDb, recs: list[dict]) -> int:
    land_mqtt(raw_db, mqtt_lines(recs), IMPORTED - timedelta(hours=1))
    import_id = land_file(raw_db, sd_lines(recs))
    process(raw_db)
    close(raw_db)
    return import_id


def cycle_once(raw_db: RawDb, results_db: ResultsDb, export: Path):
    with raw_db.connect("evaluator") as raw, results_db.connect("evaluator") as results:
        return run_cycle(raw, results, export_root=export, pipeline_version="test")


def expected_mqtt_only(recs: list[dict]) -> dict[str, int]:
    """Erwartung für measurements nach ADR 0013 C3, unabhängig vom Code gezählt."""
    counts = {"expected": 0, "uncertain": 0, "no_card": 0}
    for r in recs:
        if r["k"] != "data" or r["seq"] in (LOST_ON_MQTT, LOST_BOTH):
            continue
        on_sd = r["up"] <= LAST_CONNECTED_UP_S and r["seq"] != LOST_ON_CARD
        if on_sd:
            continue
        if r["up"] <= LAST_CONNECTED_UP_S:
            counts["expected"] += 1
        elif r["up"] < PULLED_UP_S:
            counts["uncertain"] += 1
        else:
            counts["no_card"] += 1
    return counts


def tables(results_db: ResultsDb) -> pd.DataFrame:
    with results_db.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT * FROM source_comparison_tables ORDER BY table_name, run_id")
        return pd.DataFrame(
            cur.fetchall(), columns=[c.name for c in cur.description or ()]
        )


def test_ablauf(raw_db: RawDb, results_db: ResultsDb, tmp_path: Path):
    recs = records()
    import_id = prepare(raw_db, recs)
    outcome = cycle_once(raw_db, results_db, tmp_path)
    assert (outcome.pending, outcome.ok, outcome.failed) == (1, 1, 0)

    with results_db.connect() as conn:
        row = conn.execute(
            "SELECT boot_id, import_ids, analysis_version, status, card_basis, detail_path"
            " FROM source_comparisons"
        ).fetchone()
    assert row is not None
    boot_id, import_ids, version, status, basis, path = row
    assert (boot_id, import_ids, version, status, basis) == (
        0,
        [import_id],
        ANALYSIS_VERSION,
        "ok",
        "sd_state",
    )

    t = tables(results_db).set_index(["table_name"])
    m = t.loc["measurements"]
    expected = expected_mqtt_only(recs)
    assert (m.n_mqtt_only_expected, m.n_mqtt_only_uncertain, m.n_mqtt_only_no_card) == (
        expected["expected"],
        expected["uncertain"],
        expected["no_card"],
    )
    assert expected["expected"] == 1  # nur LOST_ON_CARD
    assert (m.n_sd_only, m.n_sd_only_no_card, m.n_differing) == (1, 0, 0)
    assert (m.n_data, m.n_missing_both, m.n_beyond_n_data) == (30, 1, 0)
    assert t.loc["boots"].n_both == 1
    # Run-Start vor dem Ziehen auf beiden Wegen, das Ende nur über MQTT nach dem Ziehen.
    assert (t.loc["runs"].n_both, t.loc["runs"].n_mqtt_only_no_card) == (1, 1)
    # Telemetrie: drei vor dem Ziehen auf beiden, der Snapshot bei 28 s nur über MQTT
    # ist selbst DISCONNECTED (no_card), ebenso der bei 40 s.
    assert (t.loc["telemetry"].n_both, t.loc["telemetry"].n_mqtt_only_no_card) == (2, 2)

    detail = pd.read_parquet(tmp_path / path)
    lost = detail[
        (detail["table_name"] == "measurements") & (detail["seq"] == LOST_ON_CARD)
    ]
    assert lost[["side", "card"]].to_dict("records") == [
        {"side": "mqtt_only", "card": "expected"}
    ]
    missing = detail[detail["side"] == "missing_both"]
    assert missing["seq"].tolist() == [LOST_BOTH]
    assert oct((tmp_path / path).stat().st_mode & 0o777) == oct(0o444)


def test_idempotent(raw_db: RawDb, results_db: ResultsDb, tmp_path: Path):
    prepare(raw_db, records())
    cycle_once(raw_db, results_db, tmp_path)
    again = cycle_once(raw_db, results_db, tmp_path)
    assert (again.pending, again.ok) == (0, 0)
    with results_db.connect() as conn:
        assert conn.execute("SELECT count(*) FROM source_comparisons").fetchone() == (1,)


def test_zweiter_import_derselben_boots(
    raw_db: RawDb, results_db: ResultsDb, tmp_path: Path
):
    recs = records()
    first = prepare(raw_db, recs)
    cycle_once(raw_db, results_db, tmp_path)

    # Eine zweite Datei derselben Karte mit der Messung, die in der ersten fehlte.
    second = land_file(
        raw_db,
        [json.dumps(r) for r in recs if is_data(r, LOST_ON_CARD)],
        imported_at=IMPORTED + timedelta(hours=1),
    )
    process(raw_db)
    close(raw_db)
    outcome = cycle_once(raw_db, results_db, tmp_path)
    assert (outcome.pending, outcome.ok) == (1, 1)

    with results_db.connect() as conn:
        rows = conn.execute(
            "SELECT import_ids FROM source_comparisons ORDER BY comparison_id"
        ).fetchall()
        latest = conn.execute(
            "SELECT n_mqtt_only_expected FROM source_comparison_totals"
            " ORDER BY comparison_id DESC LIMIT 1"
        ).fetchone()
    assert rows == [([first],), ([first, second],)]
    assert latest == (0,)


def test_landed_import_wird_nicht_gesehen(
    raw_db: RawDb, results_db: ResultsDb, tmp_path: Path
):
    recs = records()
    land_mqtt(raw_db, mqtt_lines(recs), IMPORTED - timedelta(hours=1))
    land_file(raw_db, sd_lines(recs))
    process(raw_db)  # ohne close: Import bleibt landed
    outcome = cycle_once(raw_db, results_db, tmp_path)
    assert outcome.pending == 0


def test_fehler_wird_wiederholt(
    raw_db: RawDb, results_db: ResultsDb, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    prepare(raw_db, records())

    def broken(_data):
        raise RuntimeError("kaputt")

    with monkeypatch.context() as patch:
        patch.setattr(cycle, "compare_boot", broken)
        failed = cycle_once(raw_db, results_db, tmp_path)
    assert failed.failed == 1

    retried = cycle_once(raw_db, results_db, tmp_path)
    assert (retried.pending, retried.ok) == (1, 1)
    with results_db.connect() as conn:
        rows = conn.execute(
            "SELECT status, error FROM source_comparisons ORDER BY comparison_id"
        ).fetchall()
        latest = conn.execute("SELECT status FROM source_comparison_latest").fetchall()
    assert rows == [("error", "RuntimeError: kaputt"), ("ok", None)]
    assert latest == [("ok",)]


def test_rechte(raw_db: RawDb, results_db: ResultsDb):
    with (
        raw_db.connect("evaluator") as conn,
        pytest.raises(psycopg.errors.InsufficientPrivilege),
    ):
        conn.execute("DELETE FROM measurements")
    with (
        results_db.connect("evaluator") as conn,
        pytest.raises(psycopg.errors.InsufficientPrivilege),
    ):
        conn.execute("DELETE FROM source_comparisons")
    with results_db.connect("grafana_ro") as conn:
        conn.execute("SELECT * FROM source_comparison_totals")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT nextval('source_comparisons_id_seq')")


def test_once_als_prozess(raw_db: RawDb, results_db: ResultsDb, tmp_path: Path):
    prepare(raw_db, records())
    env = os.environ | raw_db.env("evaluator") | results_db.env("evaluator")
    proc = subprocess.run(  # noqa: S603 (feste Argumente)
        [
            sys.executable,
            "-m",
            "pipeline.evaluation",
            "once",
            "--export-dir",
            str(tmp_path),
        ],
        env=env,
        cwd=REPO,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert list(tmp_path.rglob("*.parquet"))


def test_dienst_gleicht_ab_und_endet(
    raw_db: RawDb, results_db: ResultsDb, tmp_path: Path
):
    prepare(raw_db, records())
    port = free_port()
    env = (
        raw_db.env("evaluator")
        | results_db.env("evaluator")
        | {"METRICS_PORT": str(port)}
    )
    service = launch(
        "pipeline.evaluation",
        env,
        tmp_path / "evaluator.jsonl",
        port,
        args=["serve", "--export-dir", str(tmp_path / "exports")],
    )
    try:
        wait_until(
            lambda: results_db_count(results_db) == 1, timeout_s=30, what="Ergebnis"
        )
        wait_until(
            lambda: (
                service.metric("pipeline_evaluation_last_cycle_timestamp_seconds") > 0
            ),
            what="Metrik",
        )
        assert (
            service.metric(
                'pipeline_evaluation_runs_total{analysis="source_comparison",result="ok"}'
            )
            == 1
        )
    finally:
        code = service.stop()
    assert code == 0
    messages = [entry.get("msg") for entry in service.logs()]
    assert "Boot abgeglichen" in messages
    assert "Dienst beendet" in messages


def results_db_count(results_db: ResultsDb) -> int:
    with results_db.connect() as conn:
        row = conn.execute("SELECT count(*) FROM source_comparisons").fetchone()
    return 0 if row is None else int(row[0])
