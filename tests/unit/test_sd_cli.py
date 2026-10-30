"""CLI des SD-Importers mit nachgebildetem Kern: Pfadsammlung, Ausgabe, Exit-Codes."""

import io
import logging
from dataclasses import replace
from pathlib import Path

import psycopg
import pytest

from pipeline.common.config.db import Target
from pipeline.common.db import DbOutage
from pipeline.sd_import import cli as cli_module
from pipeline.sd_import.archive import ArchiveError, UnreadableSource
from pipeline.sd_import.cli import CliImporter, MissingPath, collect, format_line
from pipeline.sd_import.core import ImportResult
from pipeline.sd_import.land import FallbackRejected

HASH = "3f9a0c1b2d4e" + "0" * 52


BASE = ImportResult(
    "landed",
    "run_0007.jsonl",
    HASH,
    17,
    "2026-10-20/3f9a0c1b2d4e_run_0007.jsonl",
    lines_total=86412,
    lines=86411,
    skipped=1,
)


def landed(name: str = "run_0007.jsonl", **changes) -> ImportResult:
    return replace(
        BASE, file_name=name, archive_path=f"2026-10-20/3f9a0c1b2d4e_{name}", **changes
    )


def test_pfade_sammeln(tmp_path: Path):
    for name in ["b.jsonl", "a/x.jsonl", "a/._x.jsonl", "a/y.txt", "a/z.jsonl.part"]:
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_bytes(b"x\n")
    files = collect([tmp_path / "b.jsonl", tmp_path / "a", tmp_path / "a" / "y.txt"])
    # Direkt genannte Dateien wie angegeben, Ordner gefiltert, in Argumentreihenfolge.
    assert [p.relative_to(tmp_path).as_posix() for p in files] == [
        "b.jsonl",
        "a/x.jsonl",
        "a/y.txt",
    ]
    with pytest.raises(MissingPath):
        collect([tmp_path / "fehlt"])


def test_ausgabezeilen():
    assert format_line(landed()) == (
        "landed   import_id=17 lines=86411 skipped=1       "
        "2026-10-20/3f9a0c1b2d4e_run_0007.jsonl"
    )
    assert format_line(landed(fallbacks=2)).startswith(
        "landed   import_id=17 lines=86411 skipped=1 fallbacks=2"
    )
    known = ImportResult("known", "run_0006.jsonl", HASH, 16, None)
    assert format_line(known) == f"known    import_id=16{' ' * 28} run_0006.jsonl"
    failed = ImportResult("failed", "boot_0003.jsonl", HASH, 18, "x", error="Datei leer")
    assert format_line(failed) == f"failed   Datei leer{' ' * 30} boot_0003.jsonl"


class FakeConn:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


class Harness:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        self.results: dict[str, object] = {}
        self.calls: list[str] = []
        self.connects = 0
        self.down = 0
        self.out = io.StringIO()
        self.sleeps: list[float] = []

        def fake_import(conn, path, *, archive_root):
            self.calls.append(path.name)
            outcome = self.results[path.name]
            if isinstance(outcome, list):
                outcome = outcome.pop(0)
            if isinstance(outcome, BaseException):
                raise outcome
            return outcome

        def connect():
            if self.down:
                self.down -= 1
                raise psycopg.OperationalError
            self.connects += 1
            return FakeConn()

        monkeypatch.setattr(cli_module, "import_file", fake_import)
        self.importer = CliImporter(
            connect,
            archive_root=tmp_path,
            out=self.out,
            outage=DbOutage(logging.getLogger("test"), Target.RAW),
            attempts=3,
            reconnect_min_s=0.1,
            reconnect_max_s=1.0,
            sleep=self.sleeps.append,
        )

    def run(self, *names: str) -> int:
        return self.importer.run([Path(n) for n in names])

    def lines(self) -> list[str]:
        return self.out.getvalue().splitlines()


@pytest.fixture
def h(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Harness:
    return Harness(monkeypatch, tmp_path)


def test_alle_landed_oder_known_exit_0(h: Harness):
    h.results["a.jsonl"] = landed("a.jsonl")
    h.results["b.jsonl"] = ImportResult("known", "b.jsonl", HASH, 1, None)
    assert h.run("a.jsonl", "b.jsonl") == 0
    assert [line.split()[0] for line in h.lines()] == ["landed", "known"]
    assert h.connects == 1


def test_failed_oder_fehler_exit_1_aber_alle_dateien(h: Harness):
    h.results["a.jsonl"] = ImportResult(
        "failed", "a.jsonl", HASH, 1, "x", error="Datei leer"
    )
    h.results["b.jsonl"] = UnreadableSource("Permission denied")
    h.results["c.jsonl"] = ArchiveError("No space left")
    h.results["d.jsonl"] = FallbackRejected(7, psycopg.errors.CheckViolation())
    h.results["e.jsonl"] = landed("e.jsonl")
    assert h.run("a.jsonl", "b.jsonl", "c.jsonl", "d.jsonl", "e.jsonl") == 1
    assert [line.split()[0] for line in h.lines()] == [
        "failed",
        "error",
        "error",
        "error",
        "landed",
    ]
    assert "nicht lesbar: Permission denied" in h.lines()[1]
    assert h.calls == ["a.jsonl", "b.jsonl", "c.jsonl", "d.jsonl", "e.jsonl"]


def test_db_ausfall_wird_dreimal_versucht(h: Harness):
    h.results["a.jsonl"] = [psycopg.OperationalError(), landed("a.jsonl")]
    assert h.run("a.jsonl") == 0
    assert h.calls == ["a.jsonl", "a.jsonl"]
    assert h.sleeps == [0.1]
    assert h.connects == 2


def test_db_dauerhaft_weg_exit_1(h: Harness):
    h.down = 10
    h.results["a.jsonl"] = landed("a.jsonl")
    assert h.run("a.jsonl", "b.jsonl") == 1
    assert h.lines() == [f"error    Rohdaten-DB nicht erreichbar{' ' * 12} a.jsonl"]
    assert h.sleeps == [0.1, 0.2]
    assert h.calls == []


def test_programmfehler_beendet_sofort(h: Harness):
    h.results["a.jsonl"] = psycopg.errors.UndefinedColumn()
    h.results["b.jsonl"] = landed("b.jsonl")
    assert h.run("a.jsonl", "b.jsonl") == 1
    assert h.calls == ["a.jsonl"]
    assert h.lines()[0].startswith("error    psycopg.errors.UndefinedColumn")
