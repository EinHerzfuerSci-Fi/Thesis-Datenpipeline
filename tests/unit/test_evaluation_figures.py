"""``pipeline.evaluation.figures``: Größe im Satzspiegel und Export über LuaLaTeX."""

import locale
import shutil
from collections.abc import Iterator
from pathlib import Path

import matplotlib as mpl
import pytest

mpl.use("Agg")
import matplotlib.pyplot as plt

from pipeline.evaluation.figures import (
    FONT_SIZE,
    TEXT_WIDTH_MM,
    export_figure,
    figure_size,
    thesis_style,
)

needs_lualatex = pytest.mark.skipif(
    shutil.which("lualatex") is None, reason="LuaLaTeX nicht installiert"
)


@pytest.fixture
def style() -> Iterator[None]:
    """``thesis_style`` nur für diesen Test: rcParams und Zahlenformat danach zurück."""
    numeric = locale.setlocale(locale.LC_NUMERIC)
    with mpl.rc_context():
        thesis_style()
        yield
    locale.setlocale(locale.LC_NUMERIC, numeric)
    plt.close("all")


def test_groesse_im_satzspiegel():
    width, height = figure_size()
    assert width * 25.4 == pytest.approx(TEXT_WIDTH_MM)
    assert height == pytest.approx(width * 0.62)

    half_width, half_height = figure_size(0.5, aspect=1.0)
    assert half_width == pytest.approx(width / 2)
    assert half_height == pytest.approx(half_width)


def test_stil_setzt_schrift_und_latex(style: None):
    assert mpl.rcParams["pgf.texsystem"] == "lualatex"
    assert mpl.rcParams["pgf.rcfonts"] is False
    assert "LibertinusSerif" in mpl.rcParams["pgf.preamble"]
    assert mpl.rcParams["font.size"] == FONT_SIZE
    assert mpl.rcParams["axes.formatter.use_locale"] is True
    assert locale.format_string("%.1f", 0.5) == "0,5"


def test_stil_ohne_dezimalkomma():
    numeric = locale.setlocale(locale.LC_NUMERIC)
    with mpl.rc_context():
        thesis_style(decimal_comma=False)
        assert mpl.rcParams["axes.formatter.use_locale"] is False
    assert locale.setlocale(locale.LC_NUMERIC) == numeric


@needs_lualatex
def test_export_als_pdf_in_voller_satzbreite(style: None, tmp_path: Path):
    fig, ax = plt.subplots(figsize=figure_size(1.0, 0.4))
    ax.plot([0, 1, 2], [0.5, 1.25, -1.5], label="saft1_nir")
    ax.set_xlabel(r"Zeit $t$ in s, 50 % \& „klar“")
    ax.legend()

    paths = export_figure(fig, "bild", tmp_path / "neu", formats=("pdf", "pgf"))

    assert paths == [tmp_path / "neu" / "bild.pdf", tmp_path / "neu" / "bild.pgf"]
    assert paths[0].read_bytes().startswith(b"%PDF")
    pgf = paths[1].read_text()
    # Text bleibt Text für LaTeX (Schrift der Thesis)
    assert "saft1_nir" in pgf
    assert "\\rmfamily" in pgf
    # Zeichenfläche = Satzbreite, also ohne Skalieren einbindbar
    width_in = TEXT_WIDTH_MM / 25.4
    assert f"\\pgfqpoint{{{width_in:.6f}in}}" in pgf


@needs_lualatex
def test_unmaskiertes_und_zeichen_ist_fehler(style: None, tmp_path: Path):
    fig, ax = plt.subplots(figsize=figure_size(0.5))
    ax.set_xlabel("Zeit & Wert")
    with pytest.raises(ValueError, match="Misplaced alignment tab"):
        export_figure(fig, "bild", tmp_path)
