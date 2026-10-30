"""Zeilen einer SD-Datei (ADR 0012, D2).

Eine Zeile endet mit ``\\n``; ein ``\\n`` am Dateiende beendet nur die letzte Zeile, ein
Rest ohne ``\\n`` ist eine (möglicherweise abgeschnittene) Zeile. ``line_no`` zählt die
Zeilen der Datei ab 1, auch die übersprungenen. Jede Zeile läuft durch
``decode_payload()``; ist der Text danach leer (auch nur Leerraum oder nur NUL-Bytes),
wird sie übersprungen. ``\\r`` vor dem ``\\n`` bleibt im Text (JSON-Leerraum, byte-treu).
"""

from collections.abc import Iterator
from dataclasses import dataclass
from typing import BinaryIO

from pipeline.common.config.pipeline import SD_READ_BLOCK_B
from pipeline.common.decode import decode_payload


@dataclass(frozen=True, slots=True)
class Line:
    """Eine nicht leere Zeile: Nummer in der Datei, Originalbytes (ohne ``\\n``),
    dekodierter Text und Vermerk der Dekodierung."""

    line_no: int
    raw: bytes
    text: str
    decode_note: str | None


@dataclass(frozen=True, slots=True)
class LineCount:
    """Ergebnis eines Durchgangs: ``lines_total`` ist die ``line_no`` der letzten nicht
    leeren Zeile (ADR 0012, D2), ``lines`` die Anzahl der nicht leeren, ``skipped`` die
    der übersprungenen Zeilen und ``decode_notes`` die der Zeilen mit Vermerk."""

    lines_total: int
    lines: int
    skipped: int
    decode_notes: int


def split_lines(fp: BinaryIO, *, block_size: int = SD_READ_BLOCK_B) -> Iterator[bytes]:
    """Alle Zeilen als Bytes ohne ``\\n``, blockweise gelesen; auch leere."""
    rest = b""
    while block := fp.read(block_size):
        parts = (rest + block).split(b"\n")
        rest = parts.pop()
        yield from parts
    if rest:
        yield rest


def iter_lines(fp: BinaryIO, *, block_size: int = SD_READ_BLOCK_B) -> Iterator[Line]:
    """Nicht leere Zeilen mit ihrer Nummer in der Datei; leere werden übersprungen."""
    for line_no, raw in enumerate(split_lines(fp, block_size=block_size), start=1):
        decoded = decode_payload(raw)
        if not decoded.text.strip():
            continue
        yield Line(line_no, raw, decoded.text, decoded.note)


def count_lines(fp: BinaryIO, *, block_size: int = SD_READ_BLOCK_B) -> LineCount:
    """Erster Durchgang: zählen, ohne die Zeilen zu behalten."""
    lines_total = lines = skipped = notes = 0
    for line_no, raw in enumerate(split_lines(fp, block_size=block_size), start=1):
        decoded = decode_payload(raw)
        if not decoded.text.strip():
            skipped += 1
            continue
        lines_total = line_no
        lines += 1
        if decoded.note:
            notes += 1
    return LineCount(lines_total, lines, skipped, notes)
