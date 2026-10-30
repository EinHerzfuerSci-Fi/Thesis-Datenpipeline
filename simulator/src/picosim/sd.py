"""SD-Karte eines simulierten Picos: Datensätze als JSONL-Dateien (ADR 0012, F;
``plan-simulator.md`` §4, §6).

Das Dateiformat ist **geraten**, bis die Firmware es festlegt: eine Datei je Boot unter
``<dev>/boot_<NNNN>.jsonl`` (oder je Messreihe ``run_<NNNN>.jsonl`` mit ``split="run"``,
Datensätze ohne Messreihe dann weiter in der Boot-Datei); jede Zeile ist das kompakte
JSON des Datensatzes, wie es auch per MQTT geht, aber **vor** den MQTT-Störungen.

Störungen nur für den SD-Weg (§6) wirken beim Schreiben (``flush``), also auf die
fertige Datei: abgeschnittene letzte Zeile, NUL-Block am Ende (nach oder ohne ``\\n``),
eine Zeile mit ungültigem UTF-8, eine frühere, kürzere Kopie derselben Datei. Jede Zeile
trägt ihr erwartetes Ergebnis in ``raw_processing`` (:class:`picosim.faults.Expect`);
``expected_status`` ist der Status, den der ``processor`` dem Import geben muss.

Die Dateien gehören nur in temporäre Ordner und Test-Datenbanken (ADR 0012, F1).
"""

import json
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from picosim.faults import DUPLICATE, JSON_INVALID, OK, Expect

type Split = Literal["boot", "run"]


@dataclass
class SdLine:
    line_no: int
    payload: bytes
    """Bytes der Zeile ohne ``\\n``, nach den SD-Störungen."""
    record: dict[str, Any] | None
    """Der Datensatz; ``None`` bei einer Zeile, die kein JSON (mehr) ist."""
    expect: Expect = OK
    decode_note: bool = False
    """Die Pipeline muss ``decode_note`` setzen (NUL-Bytes, ungültiges UTF-8)."""


@dataclass
class SdFile:
    relative: Path
    """Pfad relativ zum Wurzelordner der Karte."""
    dev: str
    boot: int
    run: int | None = None
    lines: list[SdLine] = field(default_factory=list)
    tail: bytes = b""
    """Bytes nach der letzten Zeile, z. B. ein NUL-Block."""
    final_newline: bool = True
    """``False``: Die letzte Zeile endet ohne ``\\n`` (abgeschnitten oder NUL-Block an ihr)."""
    truncated: bool = False
    """Letzte Zeile abgeschnitten (Stromausfall): ``error``/``json``, Import ``incomplete``."""
    skipped: int = 0
    """Zeilen, die der Importer überspringt (NUL-Block nach ``\\n``)."""

    @property
    def lines_total(self) -> int:
        """``line_no`` der letzten angelandeten Zeile (ADR 0012, D2)."""
        return self.lines[-1].line_no if self.lines else 0

    def content(self) -> bytes:
        body = b"\n".join(line.payload for line in self.lines)
        if self.lines and self.final_newline:
            body += b"\n"
        return body + self.tail

    def runs(self) -> set[int]:
        """Messreihen, zu denen Zeilen der Datei gehören (ohne Fehlerzeilen)."""
        return {
            line.record["run"]
            for line in self.lines
            if line.record is not None
            and line.record.get("run") is not None
            and line.expect.result not in {"error", "ignored"}
        }

    def expected_status(self) -> str:
        """``complete`` oder ``incomplete`` nach ADR 0009, D."""
        # Der processor prüft die letzte Zeile: error/json dort heißt abgeschnitten (P9),
        # auch wenn es eine kaputte Zeile am Ende ist.
        if self.truncated or (self.lines and self.lines[-1].expect == JSON_INVALID):
            return "incomplete"
        ends = {
            line.record["run"]
            for line in self.lines
            if line.record is not None
            and line.record.get("k") == "run"
            and line.record.get("ev") == "end"
            and line.expect.result not in {"error", "ignored"}
        }
        return "complete" if self.runs() <= ends else "incomplete"

    def to_json(self) -> dict[str, Any]:
        return {
            "path": self.relative.as_posix(),
            "dev": self.dev,
            "boot": self.boot,
            "run": self.run,
            "lines": len(self.lines),
            "lines_total": self.lines_total,
            "skipped": self.skipped,
            "truncated": self.truncated,
            "expected_status": self.expected_status(),
            "expected": _counts(self.lines),
        }


def _counts(lines: list[SdLine]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for line in lines:
        e = line.expect
        label = e.result if e.stage is None else f"{e.result}/{e.stage}"
        counts[label] = counts.get(label, 0) + 1
    return counts


class SdSink:
    """Sammelt die Datensätze je Datei im Speicher; ``flush`` schreibt sie nach ``root``."""

    def __init__(self, root: Path, *, split: Split = "boot") -> None:
        self.root = root
        self.split: Split = split
        self.files: list[SdFile] = []
        self._open: dict[tuple[str, int, int | None], SdFile] = {}
        self._pending: list[tuple[SdFile, str, Any]] = []
        """Störungen, gebunden an die Datei, die der Pico beim Aufruf gerade schreibt."""

    # Schreiben (vom Pico)

    def write(
        self, dev: str, boot: int, run: int | None, payload: bytes, expect: Expect
    ) -> None:
        key_run = run if self.split == "run" else None
        key = (dev, boot, key_run)
        sd_file = self._open.get(key)
        if sd_file is None:
            name = (
                f"run_{key_run:04d}.jsonl"
                if key_run is not None
                else f"boot_{boot:04d}.jsonl"
            )
            sd_file = SdFile(Path(dev) / name, dev, boot, key_run)
            self._open[key] = sd_file
            self.files.append(sd_file)
        record = json.loads(payload)
        sd_file.lines.append(SdLine(len(sd_file.lines) + 1, payload, record, expect))

    # Störungen (vom Szenario); wirken auf die Datei, die der Pico gerade schreibt, und
    # zwar auf ihren Stand beim Schreiben (flush)

    def _current(self, dev: str) -> SdFile | None:
        files = self.by_dev(dev)
        return files[-1] if files else None

    def _add(self, dev: str, kind: str, arg: Any) -> None:
        current = self._current(dev)
        if current is not None:
            self._pending.append((current, kind, arg))

    def truncate_last_line(self, dev: str) -> None:
        """Stromausfall beim Schreiben: Die letzte Zeile ist nur halb da."""
        self._add(dev, "truncate", None)

    def nul_tail(self, dev: str, size: int = 512, *, after_newline: bool = True) -> None:
        """NUL-Block am Dateiende (vorreservierter Sektor). Nach ``\\n``: eine Zeile, die der
        Importer überspringt; ohne ``\\n``: hängt an der letzten Zeile (``decode_note``)."""
        self._add(dev, "nul", (size, after_newline))

    def garbage_line(self, dev: str, payload: bytes = b"\xff\xfe\x00garbage") -> None:
        """Eine Zeile, die kein UTF-8 und kein JSON ist, an der Stelle, an der der Pico
        gerade schreibt: ``decode_note``, ``error``/``json``. Steht sie am Dateiende, gilt
        die Datei dem ``processor`` als abgeschnitten (``incomplete``)."""
        current = self._current(dev)
        if current is not None:
            current.lines.append(
                SdLine(
                    len(current.lines) + 1, payload, None, JSON_INVALID, decode_note=True
                )
            )

    def earlier_copy(self, dev: str, lines: int) -> None:
        """Eine frühere Kopie der Karte mit nur den ersten ``lines`` Zeilen, unter
        ``earlier/``. Wird sie zuerst importiert, sind diese Zeilen der späteren,
        vollständigen Datei ``duplicate`` (§6: zweite, längere Kopie)."""
        self._add(dev, "earlier", lines)

    # Dateien

    def by_dev(self, dev: str) -> list[SdFile]:
        return [f for f in self.files if f.dev == dev]

    def paths(self) -> Iterator[Path]:
        for sd_file in self.files:
            yield self.root / sd_file.relative

    def flush(self) -> list[Path]:
        """Störungen anwenden und alle Dateien schreiben; liefert die Pfade."""
        for sd_file, kind, arg in self._pending:
            self._apply(sd_file, kind, arg)
        self._pending = []
        written = []
        for sd_file in self.files:
            path = self.root / sd_file.relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(sd_file.content())
            written.append(path)
        return written

    def _apply(self, sd_file: SdFile, kind: str, arg: Any) -> None:
        match kind:
            case "truncate":
                if not sd_file.lines:
                    return
                last = sd_file.lines[-1]
                last.payload = last.payload[: len(last.payload) // 2]
                last.record = None
                last.expect = JSON_INVALID
                sd_file.truncated = True
                sd_file.final_newline = False
            case "nul":
                size, after_newline = arg
                # Nach einer abgeschnittenen Zeile gibt es kein \n mehr: Der Block hängt
                # an ihr, wie nach einem Stromausfall mitten im Sektor.
                if not sd_file.lines or (after_newline and sd_file.final_newline):
                    sd_file.tail = b"\x00" * size
                    sd_file.skipped += 1
                else:
                    last = sd_file.lines[-1]
                    last.payload += b"\x00" * size
                    last.decode_note = True
                    sd_file.final_newline = False
            case "earlier":
                earlier = SdFile(
                    Path("earlier") / sd_file.relative,
                    sd_file.dev,
                    sd_file.boot,
                    sd_file.run,
                    lines=[
                        SdLine(x.line_no, x.payload, x.record, x.expect, x.decode_note)
                        for x in sd_file.lines[:arg]
                    ],
                )
                for line in sd_file.lines[:arg]:
                    if line.expect.result == "ok":
                        line.expect = DUPLICATE
                self.files.insert(self.files.index(sd_file), earlier)
