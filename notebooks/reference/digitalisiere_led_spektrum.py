"""Digitalisiert das Spektrum der weißen LED (Marktech MTE4047N3-WT) aus ihrem Datenblatt.

Das Diagramm „Spectral Output“ auf Seite 2 ist eine Rastergrafik. Das Skript rendert die Seite
mit Ghostscript (600 dpi), schneidet das Diagramm aus, kalibriert die Achsen an Rahmen und
Gitterlinien und nimmt je Pixelspalte die Mitte der dunklen Kurvenpixel. Ergebnis: relative
Leistung in % auf einem 1-nm-Raster von 350 bis 850 nm.

Aufruf:  uv run python notebooks/reference/digitalisiere_led_spektrum.py <datenblatt.pdf>
Ausgabe: notebooks/reference/led_spektrum_mte4047n3_wt.csv
"""

import subprocess
import sys
import tempfile
from pathlib import Path

import numpy as np
from PIL import Image

OUT = Path(__file__).with_name("led_spektrum_mte4047n3_wt.csv")
DARK = 90  # Grauwert, unter dem ein Pixel zur Kurve oder zum Rahmen gehört


def line_centers(counts, threshold):
    """Mitten zusammenhängender Pixelgruppen, deren Zählung über der Schwelle liegt."""
    groups = []
    for i in np.flatnonzero(counts > threshold):
        if groups and i - groups[-1][-1] <= 2:
            groups[-1].append(i)
        else:
            groups.append([i])
    return [(g[0], g[-1], float(np.mean(g))) for g in groups]


def main(pdf):
    with tempfile.TemporaryDirectory() as tmp:
        png = Path(tmp) / "p2.png"
        subprocess.run(["gs", "-q", "-dNOPAUSE", "-dBATCH", "-sDEVICE=png16m", "-r600", "-dFirstPage=2",
                        "-dLastPage=2", f"-sOutputFile={png}", str(pdf)], check=True)
        page = Image.open(png).convert("L")
    w, h = page.size
    # Diagramm rechts oben auf der Seite (Anteile der Seitenbreite/-höhe)
    g = np.asarray(page.crop((int(w * 315 / 612), int(h * 170 / 792), int(w * 600 / 612), int(h * 410 / 792))),
                   dtype=int)
    dark = g < DARK
    gray = (g > 150) & (g < 225)

    # Rahmen (dunkel, dick) und Gitterlinien (grau): Spalten bzw. Zeilen mit vielen solchen Pixeln
    (l0, l1, _), (r0, r1, _) = line_centers(dark.sum(0), 0.4 * g.shape[0])
    (t0, t1, _), (b0, b1, _) = line_centers(dark.sum(1), 0.3 * g.shape[1])
    vgrid = [c for a, b, c in line_centers(gray.sum(0), 0.3 * g.shape[0]) if l1 + 10 < c < r0 - 10]
    hgrid = [c for a, b, c in line_centers(gray.sum(1), 0.25 * g.shape[1]) if t1 + 10 < c < b0 - 10]
    assert len(vgrid) == 4 and len(hgrid) == 5, (vgrid, hgrid)
    # x: 350 und 850 nm am Rahmen, 450 bis 750 nm an den Gitterlinien; stückweise linear
    x_px = [(l0 + l1) / 2, *vgrid, (r0 + r1) / 2]
    x_nm = [350, 450, 550, 650, 750, 850]
    # y: 0 % am unteren Rahmen, 20 bis 100 % an den Gitterlinien (von oben nach unten sortiert)
    y_px = [(b0 + b1) / 2, *sorted(hgrid, reverse=True)]
    y_pct = [0, 20, 40, 60, 80, 100]

    # Spalten auf oder neben Gitterlinien und Rahmen enthalten deren Pixel und fallen weg (interpoliert)
    skip = [l1, r0, *vgrid]
    nm, pct = [], []
    for col in range(l1 + 1, r0):
        if min(abs(col - s) for s in skip) <= 6:
            continue
        rows = np.flatnonzero(dark[t1 + 1:b0, col])
        if rows.size:  # Spalten ohne Kurvenpixel werden interpoliert
            nm.append(np.interp(col, x_px, x_nm))
            pct.append(np.interp(rows.mean() + t1 + 1, y_px[::-1], y_pct[::-1]))
    grid = np.arange(350, 851)
    # Vor dem ersten und nach dem letzten Kurvenpixel liegt die Kurve auf der Nulllinie
    rel = np.clip(np.interp(grid, nm, pct, left=0.0, right=0.0), 0, None)
    # Die Grafik im PDF ist grob gerastert und hochskaliert; die Treppenstufen glättet ein gleitendes
    # Mittel über 5 nm (kürzer als jede Struktur des Spektrums)
    rel = np.convolve(np.pad(rel, 2, mode="edge"), np.ones(5) / 5, mode="valid")
    header = (f"# Weiße LED Marktech MTE4047N3-WT, Datenblatt 2025-05-28, S. 2 „Spectral Output“\n"
              f"# digitalisiert mit {Path(__file__).name}, geglättet über 5 nm; Ablesegenauigkeit etwa ±2 nm und ±2 %\n")
    OUT.write_text(header + "wavelength_nm,relative_power_pct\n"
                   + "".join(f"{x},{y:.1f}\n" for x, y in zip(grid, rel)))
    peak = grid[np.argmax(rel)]
    print(f"{OUT}: Maximum {rel.max():.1f} % bei {peak} nm, Gitter x {np.round(vgrid, 1)}, y {np.round(hgrid, 1)}")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
