"""FNU-Referenzwerte aus den Messprotokollen (Excel, Blatt ``FNU-Messwerte``) laden und
den Aufnahmen der Sessions zuordnen."""

from collections.abc import Iterable
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pandas as pd
from openpyxl import load_workbook

SHEET = "FNU-Messwerte"
EXAMPLE_BLOCK = "Beispiel"

# Kopfzeile im Protokoll -> Spalte im DataFrame. Die berechneten Spalten des Protokolls
# (Mittelwert, Std.-Abw., Δ) fehlen: Sie werden hier aus den Ablesungen neu gerechnet.
_TEXT = {
    "Messblock": "block",
    "Proben-ID": "sample",
    "Run-ID(s)": "run_ids",
    "Geräte": "devices",
    "Bemerkungen / Auffälligkeiten": "notes",
}
_NUMBERS = {
    "Lösung FNU 1/3": "fnu_solution_1",
    "Lösung FNU 2/3": "fnu_solution_2",
    "Lösung FNU 3/3": "fnu_solution_3",
    "Kammer FNU 1/3": "fnu_chamber_1",
    "Kammer FNU 2/3": "fnu_chamber_2",
    "Kammer FNU 3/3": "fnu_chamber_3",
    "Venir-Referenz": "venir_reference",
}
_DATE = {"Datum": "date"}
_REQUIRED = ("Messblock", "Proben-ID", "Datum", *list(_NUMBERS)[:3])

_SOLUTION = ["fnu_solution_1", "fnu_solution_2", "fnu_solution_3"]
_CHAMBER = ["fnu_chamber_1", "fnu_chamber_2", "fnu_chamber_3"]
_COLUMNS = [
    "file",
    "row",
    "date",
    "label",
    "block",
    "sample",
    "run_ids",
    "devices",
    *_SOLUTION,
    "fnu_solution",
    "fnu_solution_std",
    *_CHAMBER,
    "fnu_chamber",
    "fnu_chamber_std",
    "venir_reference",
    "notes",
]


def load_fnu_reference(folder: Path) -> pd.DataFrame:
    """Alle Proben aus den Messprotokollen (``*.xlsx``) in ``folder``, eine Zeile je Probe.

    ``label`` benennt die Probe für ``link_fnu``: die Proben-ID, ohne sie der Messblock.
    ``fnu_solution_1..3`` sind die Ablesungen der Lösung vor dem Einfüllen,
    ``fnu_chamber_1..3`` die des Kammerinhalts nach der Messreihe; ``fnu_solution`` und
    ``fnu_chamber`` sind deren Mittelwerte, ``*_std`` die Standardabweichungen
    (Stichprobe, wie STABW in Excel). ``file`` und ``row`` nennen die Herkunft.

    Text und Datum kommen so, wie sie im Protokoll stehen; die Beispielzeile und leere
    Zeilen fehlen. Ein Wert, der keine Zahl bzw. kein Datum ist, ist ein ``ValueError``
    mit Datei und Zeile.
    """
    # "~$…" sind Sperrdateien von Excel, solange eine Mappe geöffnet ist
    files = sorted(p for p in folder.glob("*.xlsx") if not p.name.startswith("~$"))
    if not files:
        msg = f"Keine Messprotokolle (*.xlsx) in {folder}"
        raise FileNotFoundError(msg)

    rows = [row for path in files for row in _read_protocol(path)]
    read = ["file", "row", *_DATE.values(), *_TEXT.values(), *_NUMBERS.values()]
    df = pd.DataFrame(rows, columns=read)
    df["date"] = pd.to_datetime(df["date"])
    df["label"] = df["sample"].fillna(df["block"])
    numbers = list(_NUMBERS.values())
    df[numbers] = df[numbers].astype(float)  # auch Spalten, die ganz leer sind
    for mean, readings in (("fnu_solution", _SOLUTION), ("fnu_chamber", _CHAMBER)):
        df[mean] = df[readings].mean(axis=1)
        df[f"{mean}_std"] = df[readings].std(axis=1)
    return df[_COLUMNS]


# ``link_fnu`` hängt alle Spalten zu Lösung und Kammer an die Aufnahmen, außer den einzelnen
# Ablesungen; dazu zählen auch nachträglich ergänzte wie ``fnu_solution_u``.
_LINKED_PREFIXES = ("fnu_solution", "fnu_chamber")

type FnuLink = tuple[str | date, str, str, Iterable[str]]


def link_fnu(
    captures: pd.DataFrame, fnu: pd.DataFrame, links: Iterable[FnuLink]
) -> pd.DataFrame:
    """``captures`` (aus ``load_sessions``) mit den FNU-Werten der zugeordneten Probe.

    ``links`` ordnet von Hand zu, je Eintrag ``(Tag, Protokoll, Probe, Session-Titel)``:
    Die Sessions mit diesen Titeln, gemessen am ``Tag`` (lokale Zeit), gehören zur Zeile
    des Protokolls (Dateiname) mit diesem ``label``. Der Tag gehört dazu, weil Titel
    sich an anderen Tagen wiederholen können.

    Neue Spalten: ``fnu_label`` und alle Spalten von ``fnu`` zu Lösung und Kammer außer den
    einzelnen Ablesungen, also Mittelwerte, Standardabweichungen und selbst ergänzte
    Spalten wie Unsicherheiten. Aufnahmen ohne Zuordnung behalten dort leere Werte. Eine Probe, die es
    im Protokoll nicht oder mehrfach gibt, und ein Titel mit zwei Proben am selben Tag
    sind ein ``ValueError``.
    """
    readings = {*_SOLUTION, *_CHAMBER}
    carried = [
        c for c in fnu.columns if c.startswith(_LINKED_PREFIXES) and c not in readings
    ]
    rows = []
    for given_day, file, label, titles in links:
        match = fnu[(fnu["file"] == file) & (fnu["label"] == label)]
        if len(match) != 1:
            msg = f"{file}: {len(match)} Zeilen mit Probe {label!r}, erwartet genau eine"
            raise ValueError(msg)
        values = match.iloc[0][carried].to_dict()
        day = date.fromisoformat(given_day) if isinstance(given_day, str) else given_day
        names = [titles] if isinstance(titles, str) else titles
        rows += [{"day": day, "title": t, "fnu_label": label, **values} for t in names]

    table = pd.DataFrame(rows, columns=["day", "title", "fnu_label", *carried])
    if (twice := table[table.duplicated(["day", "title"])]).size:
        names = ", ".join(f"{r.title} ({r.day})" for r in twice.itertuples())
        msg = f"Session mehreren Proben zugeordnet: {names}"
        raise ValueError(msg)

    local = datetime.now().astimezone().tzinfo
    day_of_capture = captures["ts_device"].dt.tz_convert(local).dt.date
    linked = captures.assign(day=day_of_capture).merge(
        table, on=["day", "title"], how="left", validate="many_to_one"
    )
    linked.index = captures.index
    return linked.drop(columns="day")


def _read_protocol(path: Path) -> list[dict[str, Any]]:
    workbook = load_workbook(path, read_only=True, data_only=True)
    try:
        if SHEET not in workbook.sheetnames:
            msg = f"{path.name}: Blatt {SHEET!r} fehlt"
            raise ValueError(msg)
        table = list(workbook[SHEET].iter_rows(values_only=True))
    finally:
        workbook.close()

    header = {str(name).strip(): i for i, name in enumerate(table[0]) if name is not None}
    if missing := [name for name in _REQUIRED if name not in header]:
        msg = f"{path.name}: Spalten fehlen: {', '.join(missing)}"
        raise ValueError(msg)

    rows = []
    for number, cells in enumerate(table[1:], start=2):
        where = f"{path.name}, Zeile {number}"

        def cell(name: str, cells: tuple = cells) -> Any:
            index = header.get(name)
            return cells[index] if index is not None and index < len(cells) else None

        row: dict[str, Any] = {"file": path.name, "row": number}
        row |= {col: _text(cell(name)) for name, col in _TEXT.items()}
        row |= {col: _number(cell(name), where, name) for name, col in _NUMBERS.items()}
        row |= {col: _date(cell(name), where) for name, col in _DATE.items()}

        filled = [row[c] for c in ("block", "sample", *_NUMBERS.values())]
        if row["block"] == EXAMPLE_BLOCK or all(v is None for v in filled):
            continue
        rows.append(row)
    return rows


def _text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return str(value).strip() or None


def _number(value: Any, where: str, name: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        msg = f"{where}: {name!r} ist keine Zahl: {value!r}"
        raise ValueError(msg)  # noqa: TRY004  falscher Zellinhalt, kein Programmierfehler
    return float(value)


def _date(value: Any, where: str) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    try:
        return datetime.strptime(str(value).strip(), "%d.%m.%Y").date()  # noqa: DTZ007
    except ValueError:
        msg = f"{where}: Datum nicht lesbar: {value!r}"
        raise ValueError(msg) from None
