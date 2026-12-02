"""``load_fnu_reference``: Messprotokolle (Excel) als Referenztabelle lesen."""

from datetime import date, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from openpyxl import Workbook

from pipeline.evaluation.fnu import SHEET, link_fnu, load_fnu_reference

HEADER = [
    "Nr.",
    "Messblock",
    "Proben-ID",
    "Run-ID(s)",
    "Geräte",
    "Datum",
    "Lösung FNU 1/3",
    "Lösung FNU 2/3",
    "Lösung FNU 3/3",
    "Lösung Mittelwert [FNU]",
    "Kammer FNU 1/3",
    "Kammer FNU 2/3",
    "Kammer FNU 3/3",
    "Venir-Referenz",
    "Bemerkungen / Auffälligkeiten",
]
EXAMPLE = ["-", "Beispiel", "BSP-01", "R001", 1, datetime(2026, 11, 18), 48.2, 47.9, 48.6]  # noqa: DTZ001
# Mittelwert-Zelle absichtlich falsch: Sie wird nicht gelesen, sondern neu gerechnet
SAFT = [
    1,
    "saft 50/50",
    "saft1",
    None,
    1.2,
    "20.11.2026",
    380,
    377,
    377,
    999,
    390,
    390,
    390,
]
TEICH = [2, " teich_wasser ", "teich", 87, None, datetime(2026, 11, 20), 23.5, 23.6, 23.3]  # noqa: DTZ001


def protocol(
    folder: Path,
    *rows: list[Any],
    name: str = "protokoll.xlsx",
    header: list[str] = HEADER,
    sheet: str = SHEET,
) -> Path:
    workbook = Workbook()
    worksheet = workbook.active
    assert worksheet is not None
    worksheet.title = sheet
    for row in (header, *rows):
        worksheet.append(row)
    workbook.save(folder / name)
    return folder


def test_eine_zeile_je_probe(tmp_path: Path):
    df = load_fnu_reference(protocol(tmp_path, EXAMPLE, SAFT, TEICH))

    assert df["sample"].tolist() == ["saft1", "teich"]  # Beispielzeile fehlt
    assert df["row"].tolist() == [3, 4]
    assert df["file"].unique().tolist() == ["protokoll.xlsx"]
    assert df["block"].tolist() == ["saft 50/50", "teich_wasser"]
    # Text- und Datumszellen wie im Protokoll, Zahlen in Textspalten als Text
    assert df["date"].tolist() == [pd.Timestamp("2026-11-20")] * 2
    assert df["devices"].tolist()[0] == "1.2"
    assert df["run_ids"].tolist()[1] == "87"
    assert df["run_ids"].isna().tolist() == [True, False]


def test_mittelwert_und_streuung_aus_den_ablesungen(tmp_path: Path):
    df = load_fnu_reference(protocol(tmp_path, SAFT, TEICH))
    saft, teich = df.iloc[0], df.iloc[1]

    assert saft["fnu_solution"] == pytest.approx(378)
    assert saft["fnu_solution_std"] == pytest.approx(3**0.5)
    assert saft["fnu_chamber"] == pytest.approx(390)
    assert saft["fnu_chamber_std"] == pytest.approx(0)
    assert teich["fnu_solution"] == pytest.approx(23.4667, abs=1e-4)
    # Ohne Ablesungen der Kammer bleibt der Mittelwert leer
    assert pd.isna(teich["fnu_chamber"])
    assert pd.isna(teich["fnu_chamber_std"])
    assert df["venir_reference"].dtype == float


def test_teilweise_ausgefuellte_und_leere_zeilen(tmp_path: Path):
    only_block = [3, "chlorophyll", "c2"]
    only_number = [4]
    no_number = [None, "klares Wasser", None, "d1(118)", None, "20.11.2026", 4.68, 4.78]
    empty: list[Any] = []
    df = load_fnu_reference(
        protocol(tmp_path, SAFT, only_block, only_number, empty, no_number)
    )

    assert df["row"].tolist() == [2, 3, 6]
    assert df["block"].tolist() == ["saft 50/50", "chlorophyll", "klares Wasser"]
    # Ohne Proben-ID benennt der Messblock die Probe
    assert df["label"].tolist() == ["saft1", "c2", "klares Wasser"]
    assert pd.isna(df["date"].iloc[1])
    assert df["fnu_solution"].iloc[2] == pytest.approx(4.73)


def test_mehrere_protokolle_auch_ohne_optionale_spalten(tmp_path: Path):
    old_header = [h for h in HEADER if h != "Geräte"]
    old_row = [1, "Saft", "SAFT-01", None, "17.11.2026", 633, 632, 634]
    protocol(tmp_path, old_row, name="a.xlsx", header=old_header)
    protocol(tmp_path, SAFT, name="b.xlsx")
    (tmp_path / "~$b.xlsx").write_bytes(b"Sperrdatei von Excel")

    df = load_fnu_reference(tmp_path)

    assert df["file"].tolist() == ["a.xlsx", "b.xlsx"]
    assert df["devices"].isna().tolist() == [True, False]
    assert df["fnu_solution"].tolist() == pytest.approx([633, 378])


@pytest.mark.parametrize(
    ("row", "message"),
    [
        ([1, "x", "y", None, None, "20.11.2026", "viel"], "Zeile 2: 'Lösung FNU 1/3'"),
        ([1, "x", "y", None, None, "gestern", 1.0], "Zeile 2: Datum nicht lesbar"),
        ([1, "x", "y", None, None, "2026-11-20", 1.0], "Zeile 2: Datum nicht lesbar"),
    ],
)
def test_unlesbare_zelle_nennt_datei_und_zeile(tmp_path: Path, row: list, message: str):
    with pytest.raises(ValueError, match=f"protokoll.xlsx, {message}"):
        load_fnu_reference(protocol(tmp_path, row))


def test_falsches_blatt_oder_fehlende_spalte(tmp_path: Path):
    with pytest.raises(ValueError, match="Blatt 'FNU-Messwerte' fehlt"):
        load_fnu_reference(protocol(tmp_path, SAFT, sheet="Tabelle1"))

    header = [h for h in HEADER if h != "Datum"]
    with pytest.raises(ValueError, match="Spalten fehlen: Datum"):
        load_fnu_reference(protocol(tmp_path, name="b.xlsx", header=header))


def test_ordner_ohne_protokolle(tmp_path: Path):
    with pytest.raises(FileNotFoundError, match="Keine Messprotokolle"):
        load_fnu_reference(tmp_path)


# link_fnu ------------------------------------------------------------------------------

DAY = "2026-11-20"
FILE = "protokoll.xlsx"


def captures(*rows: tuple[str, str]) -> pd.DataFrame:
    """Aufnahmen wie aus ``load_sessions``, hier nur Titel und Zeitpunkt (lokale Zeit)."""
    local = datetime.now().astimezone().tzinfo
    return pd.DataFrame(
        {
            "title": [title for title, _ in rows],
            "ts_device": pd.to_datetime([ts for _, ts in rows]).tz_localize(local),
            "nir": range(len(rows)),
        },
        index=range(10, 10 + len(rows)),
    )


@pytest.fixture
def fnu(tmp_path: Path) -> pd.DataFrame:
    return load_fnu_reference(protocol(tmp_path, SAFT, TEICH))


def test_fnu_an_den_aufnahmen_der_zugeordneten_sessions(fnu: pd.DataFrame):
    caps = captures(
        ("saft1_nir", "2026-11-20 14:01"),
        ("saft1_nir", "2026-11-20 14:02"),
        ("saft1_clear", "2026-11-20 13:50"),
        ("teich_nir", "2026-11-20 23:59"),
        ("teich_std", "2026-11-20 00:00"),
        # Gleicher Titel an einem anderen Tag gehört nicht dazu
        ("saft1_nir", "2026-11-21 00:00"),
    )
    links = (
        (DAY, FILE, "saft1", ("saft1_nir",)),
        (date(2026, 11, 20), FILE, "teich", ["teich_nir", "teich_std"]),
    )

    linked = link_fnu(caps, fnu, links)

    labels = linked["fnu_label"].fillna("-").tolist()
    assert labels == ["saft1", "saft1", "-", "teich", "teich", "-"]
    assert linked["fnu_solution"].tolist()[:2] == pytest.approx([378, 378])
    assert linked["fnu_solution_std"].iloc[0] == pytest.approx(3**0.5)
    assert linked["fnu_chamber"].iloc[0] == pytest.approx(390)
    assert linked["fnu_solution"].iloc[3] == pytest.approx(23.4667, abs=1e-4)
    assert linked["fnu_solution"].isna().tolist() == [
        False,
        False,
        True,
        False,
        False,
        True,
    ]
    # Zeilen, Reihenfolge und Index der Aufnahmen bleiben; die Eingabe bleibt unverändert
    assert linked.index.tolist() == caps.index.tolist()
    assert linked["nir"].tolist() == caps["nir"].tolist()
    assert "fnu_label" not in caps.columns
    assert "day" not in linked.columns


def test_ein_titel_als_text_und_ohne_links(fnu: pd.DataFrame):
    caps = captures(("saft1_nir", "2026-11-20 14:01"))
    assert link_fnu(caps, fnu, [(DAY, FILE, "saft1", "saft1_nir")])[
        "fnu_label"
    ].tolist() == ["saft1"]
    assert link_fnu(caps, fnu, [])["fnu_solution"].isna().all()


@pytest.mark.parametrize(
    ("links", "message"),
    [
        ([(DAY, FILE, "saft9", ("saft1_nir",))], "0 Zeilen mit Probe 'saft9'"),
        ([(DAY, "anderes.xlsx", "saft1", ("saft1_nir",))], "anderes.xlsx: 0 Zeilen"),
        (
            [(DAY, FILE, "saft1", ("x",)), (DAY, FILE, "teich", ("x",))],
            "mehreren Proben zugeordnet: x",
        ),
    ],
)
def test_falsche_zuordnung_ist_fehler(fnu: pd.DataFrame, links: list, message: str):
    with pytest.raises(ValueError, match=message):
        link_fnu(captures(("x", "2026-11-20 12:00")), fnu, links)


def test_probe_doppelt_im_protokoll_ist_fehler(tmp_path: Path):
    fnu = load_fnu_reference(protocol(tmp_path, SAFT, SAFT))
    with pytest.raises(ValueError, match="2 Zeilen mit Probe 'saft1'"):
        link_fnu(captures(("x", "2026-11-20 12:00")), fnu, [(DAY, FILE, "saft1", ("x",))])


def test_selbst_ergaenzte_spalten_kommen_mit(fnu: pd.DataFrame):
    fnu = fnu.assign(fnu_solution_u=[4.5, 0.3], hinweis="bleibt im Protokoll")
    caps = captures(("saft1_nir", "2026-11-20 14:01"), ("frei", "2026-11-20 14:02"))

    linked = link_fnu(caps, fnu, [(DAY, FILE, "saft1", "saft1_nir")])

    assert linked["fnu_solution_u"].iloc[0] == pytest.approx(4.5)
    assert pd.isna(linked["fnu_solution_u"].iloc[1])
    # Einzelne Ablesungen und fremde Spalten bleiben im Protokoll
    assert "fnu_solution_1" not in linked.columns
    assert "hinweis" not in linked.columns
