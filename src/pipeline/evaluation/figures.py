"""Abbildungen für die Thesis exportieren: Text von LuaLaTeX gesetzt, in den Schriften und
der Satzbreite des Dokuments.

Braucht matplotlib (Gruppe ``notebooks``) und ein installiertes LuaLaTeX mit den
Libertinus-Schriften (TeX Live).
"""

import locale
from collections.abc import Iterable
from pathlib import Path

import matplotlib as mpl
from matplotlib.figure import Figure

# Satzspiegel der Thesis: A4 (210 mm) mit 2 cm Rand links und rechts
TEXT_WIDTH_MM = 170.0
MM_PER_INCH = 25.4

# 12-pt-Dokument: Beschriftungen in \footnotesize (10 pt), Achsenwerte in \scriptsize+ (9 pt)
FONT_SIZE = 10
SMALL_FONT_SIZE = 9

# Wie preamble/packages.tex der Thesis: Schriften über Dateinamen aus TeX Live
_PREAMBLE = r"""
\usepackage{amsmath}
\usepackage{fontspec}
\usepackage{unicode-math}
\setmainfont{LibertinusSerif}[
  Extension      = .otf,
  UprightFont    = *-Regular,
  BoldFont       = *-Bold,
  ItalicFont     = *-Italic,
  BoldItalicFont = *-BoldItalic,
]
\setmathfont{LibertinusMath-Regular.otf}
"""


def thesis_style(*, decimal_comma: bool = True) -> None:
    """Einmal je Notebook vor dem ersten Plot aufrufen: Schriftgrößen und LaTeX-Einstellungen.

    Die Größen müssen beim Zeichnen schon gelten, nicht erst beim Speichern. Am Bildschirm
    zeigt das Notebook weiter die schnelle Vorschau ohne LaTeX; erst ``export_figure``
    lässt den Text von LuaLaTeX setzen. ``decimal_comma`` schreibt Achsenwerte mit Komma
    (wie ``siunitx`` in der Thesis).
    """
    mpl.rcParams.update(
        {
            "pgf.texsystem": "lualatex",
            "pgf.rcfonts": False,  # Schriften kommen aus der Präambel, nicht aus rcParams
            "pgf.preamble": _PREAMBLE,
            "font.family": "serif",
            "font.size": FONT_SIZE,
            "axes.titlesize": FONT_SIZE,
            "axes.labelsize": FONT_SIZE,
            "figure.titlesize": FONT_SIZE,
            "xtick.labelsize": SMALL_FONT_SIZE,
            "ytick.labelsize": SMALL_FONT_SIZE,
            "legend.fontsize": SMALL_FONT_SIZE,
            # Abstände erst beim Speichern festlegen, mit den Textmaßen aus LaTeX
            "figure.constrained_layout.use": True,
            "axes.formatter.use_locale": decimal_comma,
        }
    )
    if decimal_comma:
        locale.setlocale(locale.LC_NUMERIC, "de_DE.UTF-8")


def figure_size(width: float = 1.0, aspect: float = 0.62) -> tuple[float, float]:
    """``figsize`` in Zoll für eine Abbildung über ``width`` der Satzbreite (1.0 = ganze
    Breite, 0.5 = halbe); ``aspect`` ist Höhe durch Breite."""
    inches = width * TEXT_WIDTH_MM / MM_PER_INCH
    return inches, inches * aspect


def export_figure(
    fig: Figure, name: str, folder: Path, *, formats: Iterable[str] = ("pdf",)
) -> list[Path]:
    """``fig`` als ``folder/name.<format>`` speichern, Text von LuaLaTeX gesetzt.

    ``pdf`` ist für ``\\includegraphics``, ``pgf`` für ``\\input`` (dann setzt das Dokument
    den Text selbst). Die Abbildung behält genau ihre ``figsize``; mit ``figure_size``
    angelegt, passt sie ohne Skalieren in den Satzspiegel. Liefert die geschriebenen
    Dateien.

    Beschriftungen sind LaTeX-Text: ``$...$`` ist Mathesatz, ``&`` und ``#`` müssen als
    ``\\&`` und ``\\#`` geschrieben werden; ``_`` und ``%`` dürfen so stehen. Für ``pgf``
    per ``\\input`` braucht das Dokument dazu ``\\usepackage[strings]{underscore}``.
    """
    folder.mkdir(parents=True, exist_ok=True)
    paths = [folder / f"{name}.{suffix}" for suffix in formats]
    for path in paths:
        fig.savefig(path, backend="pgf")
    return paths
