"""``session_titles`` und ``load_sessions`` gegen die Rohdaten-DB, gelesen als ``evaluator``.

Bestand der Tests (Zeiten in UTC):

- ``alpha`` (10.11. 12:00): Run 1 auf Measure1, Run 1 auf Measure2
- ``beta`` (10.11. 12:30): Run 2 auf Measure1
- ``alpha`` (12.11. 12:00, gleicher Titel): Run 3 auf Measure1, nach Umbenennung in
  ``Renamed`` (Boot 2)
- ``leer`` (12.11. 12:30): ohne Runs
- eine Platzhalter-Session ohne Titel

Jeder Run hat zwei Zyklen mit je einer dark- und einer nir-Aufnahme.
"""

import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
from containers import RawDb
from psycopg import sql

from pipeline.evaluation.sessions import load_sessions, session_titles

pytestmark = pytest.mark.integration

M1 = "aaaaaaaaaaaaaaa1"
M2 = "aaaaaaaaaaaaaaa2"

ALPHA_1 = uuid.UUID(int=1)
BETA = uuid.UUID(int=2)
ALPHA_2 = uuid.UUID(int=3)
EMPTY = uuid.UUID(int=4)
PLACEHOLDER = uuid.UUID(int=5)

T_ALPHA_1 = datetime(2026, 11, 10, 12, 0, tzinfo=UTC)
T_BETA = datetime(2026, 11, 10, 12, 30, tzinfo=UTC)
T_ALPHA_2 = datetime(2026, 11, 12, 12, 0, tzinfo=UTC)
T_EMPTY = datetime(2026, 11, 12, 12, 30, tzinfo=UTC)

# Ein Datum gilt in der lokalen Zeit des Rechners: die Tage der Sessions dort ablesen,
# damit die Tests in jeder Zeitzone gelten.
DAY_1 = T_ALPHA_1.astimezone().date()
DAY_BETWEEN = DAY_1 + timedelta(days=1)
DAY_2 = T_ALPHA_2.astimezone().date()

CHANNELS = (
    "f1",
    "f2",
    "f3",
    "f4",
    "f5",
    "f6",
    "f7",
    "f8",
    "fz",
    "fy",
    "fxl",
    "nir",
    "vis",
)
CYCLES = 2
CAPTURES = (("dark", 0), ("nir", 100))  # (ill, nir-Wert) je capture_idx
ROWS_PER_RUN = CYCLES * len(CAPTURES)


def insert(conn: psycopg.Connection, table: str, **values: Any) -> None:
    query = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        sql.Identifier(table),
        sql.SQL(", ").join(map(sql.Identifier, values)),
        sql.SQL(", ").join(sql.Placeholder() * len(values)),
    )
    conn.execute(query, list(values.values()))


def boot(conn: psycopg.Connection, device: str, boot_id: int, name: str | None) -> None:
    ts = T_ALPHA_1 + timedelta(days=boot_id)
    insert(
        conn,
        "boots",
        device_id=device,
        boot_id=boot_id,
        created_at=ts,
        ts_anchor=ts,
        fw="test",
        device_name=name,
        ts_device=ts,
        ts_quality="estimated",
        uptime_ms=0,
        ts_received=ts,
        source="mqtt",
    )


def capture(
    conn: psycopg.Connection,
    device: str,
    boot_id: int,
    run_id: int,
    ts: datetime,
    seq: int,
    capture_idx: int,
    *,
    source: str = "mqtt",
    nir: int | None = None,
) -> None:
    ill, default_nir = CAPTURES[capture_idx]
    channels = dict.fromkeys(CHANNELS, 0) | {"nir": default_nir if nir is None else nir}
    ts_device = ts + timedelta(seconds=seq)
    insert(
        conn,
        "tcs_captures",
        device_id=device,
        boot_id=boot_id,
        run_id=run_id,
        seq=seq,
        source=source,
        ts_device=ts_device,
        ts_quality="estimated",
        uptime_ms=1000 * seq,
        ts_received=ts_device,
        capture_idx=capture_idx,
        ill=ill,
        gated=False,
        led_nir=float(ill == "nir"),
        led_blue=0.0,
        led_vis=0.0,
        dt_ms=0,
        gain=5,
        atime=29,
        astep=3999,
        sat=False,
        **channels,
    )


def run(
    conn: psycopg.Connection,
    device: str,
    boot_id: int,
    run_id: int,
    session: uuid.UUID,
    ts: datetime,
) -> None:
    insert(
        conn,
        "runs",
        device_id=device,
        run_id=run_id,
        boot_id=boot_id,
        session_id=session,
        created_at=ts,
        ts_start=ts,
        ts_quality_start="estimated",
        uptime_start_ms=0,
        seq_start=0,
        profile="standard",
        sample_interval_ms=1000,
        gain_mode="fixed",
    )
    for seq in range(CYCLES):
        for capture_idx in range(len(CAPTURES)):
            capture(conn, device, boot_id, run_id, ts, seq, capture_idx)


@pytest.fixture
def conn(raw_db: RawDb) -> Iterator[psycopg.Connection]:
    """Verbindung als ``evaluator`` auf den Bestand aus dem Modul-Docstring."""
    with raw_db.connect() as admin:
        for device in (M1, M2):
            insert(admin, "devices", device_id=device, first_seen=T_ALPHA_1)
        boot(admin, M1, 1, "Measure1")
        boot(admin, M1, 2, "Renamed")
        boot(admin, M2, 1, "Measure2")

        for session, title, ts in (
            (ALPHA_1, "alpha", T_ALPHA_1),
            (BETA, "beta", T_BETA),
            (ALPHA_2, "alpha", T_ALPHA_2),
            (EMPTY, "leer", T_EMPTY),
        ):
            insert(
                admin,
                "sessions",
                session_id=session,
                title=title,
                variety="calibration",
                created_at=ts,
                ts_received=ts,
            )
        insert(
            admin,
            "sessions",
            session_id=PLACEHOLDER,
            is_placeholder=True,
            ts_received=T_ALPHA_1,
        )

        run(admin, M1, 1, 1, ALPHA_1, T_ALPHA_1)
        run(admin, M2, 1, 1, ALPHA_1, T_ALPHA_1)
        run(admin, M1, 1, 2, BETA, T_BETA)
        run(admin, M1, 2, 3, ALPHA_2, T_ALPHA_2)

    with raw_db.connect("evaluator") as evaluator:
        yield evaluator


def runs_of(df: Any) -> set[tuple[str, int]]:
    return set(zip(df["device_id"], df["run_id"], strict=True))


# session_titles ------------------------------------------------------------------------


def test_titel_ohne_zeitraum_einmal_und_nach_erster_anlage(conn):
    # ``alpha`` gibt es zweimal, der Platzhalter hat keinen Titel
    assert session_titles(conn) == ("alpha", "beta", "leer")


@pytest.mark.parametrize(
    ("created", "expected"),
    [
        ((T_ALPHA_1, T_ALPHA_2), ("alpha", "beta")),
        # Start inklusive, Ende exklusiv
        ((T_BETA, T_EMPTY), ("beta", "alpha")),
        ((T_BETA, None), ("beta", "alpha", "leer")),
        ((None, T_BETA), ("alpha",)),
        ((T_EMPTY + timedelta(seconds=1), None), ()),
        # Ein Datum als Ende schließt den ganzen Tag ein
        ((DAY_1, DAY_1), ("alpha", "beta")),
        ((DAY_1.isoformat(), DAY_1.isoformat()), ("alpha", "beta")),
        ((DAY_BETWEEN, DAY_2), ("alpha", "leer")),
        ((DAY_BETWEEN, DAY_BETWEEN), ()),
    ],
)
def test_titel_im_zeitraum(conn, created, expected):
    assert session_titles(conn, created) == expected


# load_sessions -------------------------------------------------------------------------


def test_eine_zeile_je_aufnahme(conn):
    df = load_sessions(conn, ("alpha", "beta"))

    assert len(df) == 4 * ROWS_PER_RUN
    assert runs_of(df) == {(M1, 1), (M2, 1), (M1, 2), (M1, 3)}
    assert not df.duplicated(["device_id", "run_id", "seq", "capture_idx"]).any()
    assert set(CHANNELS) <= set(df.columns)

    first = df[(df["device_id"] == M1) & (df["run_id"] == 1)]
    assert first["seq"].tolist() == [0, 0, 1, 1]
    assert first["capture_idx"].tolist() == [0, 1, 0, 1]
    assert first["ill"].tolist() == ["dark", "nir", "dark", "nir"]
    assert first["nir"].tolist() == [0, 100, 0, 100]
    assert first["ts_device"].iloc[0] == T_ALPHA_1
    row = first.iloc[0]
    assert (row["title"], row["variety"], row["session_id"]) == (
        "alpha",
        "calibration",
        ALPHA_1,
    )
    assert (row["device_name"], row["profile"], row["gain_mode"]) == (
        "Measure1",
        "standard",
        "fixed",
    )


def test_gleicher_titel_liefert_beide_sessions(conn):
    df = load_sessions(conn, "alpha")
    assert set(df["session_id"]) == {ALPHA_1, ALPHA_2}
    assert runs_of(df) == {(M1, 1), (M2, 1), (M1, 3)}


def test_sd_kopie_gewinnt(raw_db, conn):
    with raw_db.connect() as admin:
        capture(admin, M1, 1, 1, T_ALPHA_1, seq=0, capture_idx=1, source="sd", nir=777)

    df = load_sessions(conn, "alpha", device="Measure1")

    assert len(df) == ROWS_PER_RUN
    assert df["nir"].tolist() == [0, 777, 0, 100]


@pytest.mark.parametrize(
    ("device", "expected"),
    [
        ("Measure1", {(M1, 1), (M1, 2)}),
        ("Measure2", {(M2, 1)}),
        (("Measure1", "Measure2"), {(M1, 1), (M2, 1), (M1, 2)}),
        # Der Name steht am Boot: Run 3 lief nach der Umbenennung
        ("Renamed", {(M1, 3)}),
        ("Unbekannt", set()),
    ],
)
def test_filter_nach_geraetename(conn, device, expected):
    assert runs_of(load_sessions(conn, ("alpha", "beta"), device=device)) == expected


@pytest.mark.parametrize(
    ("created", "expected"),
    [
        ((DAY_1, DAY_1), {ALPHA_1}),
        ((DAY_1.isoformat(), None), {ALPHA_1, ALPHA_2}),
        ((T_ALPHA_2, None), {ALPHA_2}),
        # Ende exklusiv
        ((None, T_ALPHA_2), {ALPHA_1}),
        ((T_ALPHA_1, T_ALPHA_2 + timedelta(seconds=1)), {ALPHA_1, ALPHA_2}),
        ((DAY_BETWEEN, DAY_BETWEEN), set()),
    ],
)
def test_zeitraum_waehlt_sessions_nach_anlage(conn, created, expected):
    assert set(load_sessions(conn, "alpha", created=created)["session_id"]) == expected


def test_geraet_und_zeitraum_zusammen(conn):
    df = load_sessions(conn, ("alpha", "beta"), device="Measure1", created=(T_BETA, None))
    assert runs_of(df) == {(M1, 2)}


def test_unbekannter_titel_ist_fehler(conn):
    with pytest.raises(ValueError, match="Keine Session mit Titel: gamma, delta"):
        load_sessions(conn, ("alpha", "gamma", "delta"))


def test_ohne_treffer_leer_mit_allen_spalten(conn):
    full = load_sessions(conn, "alpha")
    for df in (
        load_sessions(conn, "leer"),
        load_sessions(conn, "alpha", device="Unbekannt"),
        load_sessions(conn, "alpha", created=("2030-01-01", None)),
    ):
        assert df.empty
        assert list(df.columns) == list(full.columns)


def test_titel_eines_zeitraums_laden(conn):
    day = (DAY_1, DAY_1)
    titles = session_titles(conn, day)
    assert titles == ("alpha", "beta")

    # Ohne Zeitraum käme über den Titel auch die zweite ``alpha``-Session mit
    assert runs_of(load_sessions(conn, titles)) == {(M1, 1), (M2, 1), (M1, 2), (M1, 3)}
    assert runs_of(load_sessions(conn, titles, created=day)) == {
        (M1, 1),
        (M2, 1),
        (M1, 2),
    }
