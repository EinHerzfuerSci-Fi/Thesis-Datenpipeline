"""Schreibt DEPENDENCIES.md: direkte Abhängigkeiten mit installierter Version und Lizenz.

Die Namen stammen aus pyproject.toml, je eine Tabelle für [project].dependencies
(Laufzeit, auch im Docker-Image) und für jede Gruppe aus [dependency-groups].
Version und Lizenz kommen aus den Metadaten der installierten Pakete. Die Tabelle
zeigt also die Versionen, mit denen tatsächlich gearbeitet wurde, nicht die
Untergrenzen aus pyproject.toml.

Übernommen aus Thesis-Datenauswertung (scripts/abhaengigkeiten.py), ergänzt um die
Abhängigkeitsgruppen, die es dort nicht gibt.

Aufruf aus der Projektwurzel (alle Gruppen müssen installiert sein, das ist mit
default-groups der Standard von uv sync):

    uv run python tools/abhaengigkeiten.py
"""

import re
import tomllib
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path

WURZEL = Path(__file__).resolve().parent.parent
ZIEL = WURZEL / "DEPENDENCIES.md"
AUFRUF = "uv run python tools/abhaengigkeiten.py"


def paketname(anforderung: str) -> str:
    """Schneidet Versionsangaben, Extras und Marker ab: 'pandas>=3.0' -> 'pandas'."""
    return re.split(r"[<>=~!\[;@ ]", anforderung, maxsplit=1)[0]


def lizenz(name: str) -> str:
    """Kurze Lizenzangabe in derselben Reihenfolge wie pip-licenses (--from=mixed).

    Zuerst die Trove-Klassifikatoren, dann der SPDX-Ausdruck, zuletzt das freie
    Feld License. Viele Pakete legen dort den ganzen Lizenztext ab, daher zählt
    nur dessen erste Zeile.
    """
    meta = distribution(name).metadata
    klassen = [
        k.split(" :: ")[-1]
        for k in meta.get_all("Classifier") or []
        if k.startswith("License ::")
    ]
    if klassen:
        return ", ".join(klassen)
    if ausdruck := meta.get("License-Expression"):
        return ausdruck
    if text := (meta.get("License") or "").strip():
        return text.splitlines()[0].strip()
    return "UNKNOWN"


def tabelle(anforderungen: list[str]) -> list[str]:
    zeilen = ["| Name | Version | Lizenz |", "|------|---------|--------|"]
    for name in sorted(map(paketname, anforderungen), key=str.lower):
        try:
            dist = distribution(name)
        except PackageNotFoundError:
            zeilen.append(f"| {name} | nicht installiert | |")
            continue
        zeilen.append(f"| {dist.metadata['Name']} | {dist.version} | {lizenz(name)} |")
    return zeilen


def main() -> None:
    pyproject = tomllib.loads((WURZEL / "pyproject.toml").read_text(encoding="utf-8"))
    abschnitte = {
        "Laufzeit (`[project].dependencies`, auch im Docker-Image)": pyproject["project"][
            "dependencies"
        ],
        **{
            f"Gruppe `{gruppe}`": eintraege
            for gruppe, eintraege in pyproject.get("dependency-groups", {}).items()
        },
    }
    zeilen = ["# Direkte Abhängigkeiten", "", f"Erzeugt mit `{AUFRUF}`."]
    anzahl = 0
    for titel, anforderungen in abschnitte.items():
        zeilen += ["", f"## {titel}", "", *tabelle(anforderungen)]
        anzahl += len(anforderungen)
    ZIEL.write_text("\n".join(zeilen) + "\n", encoding="utf-8")
    print(f"{ZIEL.name}: {anzahl} Pakete in {len(abschnitte)} Abschnitten")


if __name__ == "__main__":
    main()
