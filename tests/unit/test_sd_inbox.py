"""Warteliste und Aufräumen der Inbox (ADR 0012, B1, C2), ohne watchdog und DB."""

from pathlib import Path

from pipeline.sd_import.core import ImportResult
from pipeline.sd_import.inbox import Inbox

HASH = "ab" * 32


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_doppelte_meldungen_ergeben_einen_eintrag(tmp_path: Path):
    clock = Clock()
    inbox = Inbox(tmp_path, clock=clock)
    path = tmp_path / "a.jsonl"
    inbox.enqueue(path)
    inbox.enqueue(path)
    inbox.enqueue(path, delay_s=5.0)  # später fällig ändert den früheren Termin nicht
    assert inbox.pending() == 1
    assert inbox.next(0.0) == path
    assert inbox.next(0.0) is None


def test_faelligkeit_und_reihenfolge(tmp_path: Path):
    clock = Clock()
    inbox = Inbox(tmp_path, clock=clock)
    a, b = tmp_path / "a.jsonl", tmp_path / "b.jsonl"
    inbox.enqueue(a, delay_s=2.0)
    inbox.enqueue(b, delay_s=1.0)
    assert inbox.next(0.0) is None  # beide noch nicht fällig
    clock.now = 1.0
    assert inbox.next(0.0) == b
    assert inbox.next(0.0) is None
    clock.now = 2.0
    assert inbox.next(0.0) == a


def test_frueherer_termin_gewinnt(tmp_path: Path):
    clock = Clock()
    inbox = Inbox(tmp_path, clock=clock)
    path = tmp_path / "a.jsonl"
    inbox.enqueue(path, delay_s=5.0)
    inbox.enqueue(path)
    assert inbox.next(0.0) == path


def test_scan_findet_kandidaten_und_warnt_einmal(tmp_path: Path, caplog):
    inbox = Inbox(tmp_path)
    inbox.prepare()
    for name in [
        "a.jsonl",
        "sub/b.jsonl",
        "known/c.jsonl",
        "d.txt",
        ".DS_Store",
        "e.part",
    ]:
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_bytes(b"x\n")
    with caplog.at_level("WARNING", logger="pipeline.sd_import.inbox"):
        assert inbox.scan() == 2
        assert inbox.scan() == 2
    assert inbox.pending() == 2
    warnings = [r for r in caplog.records if r.levelname == "WARNING"]
    assert [r.file_name for r in warnings] == ["d.txt"]


def test_ereignis_pfade_werden_gefiltert(tmp_path: Path):
    inbox = Inbox(tmp_path)
    inbox.on_event_path(str(tmp_path / "a.jsonl"))
    inbox.on_event_path(str(tmp_path / "known" / "b.jsonl"))
    inbox.on_event_path(str(tmp_path / "c.jsonl.part"))
    inbox.on_event_path(str(tmp_path / "._d.jsonl"))
    inbox.on_event_path("/anderswo/e.jsonl")
    assert inbox.pending() == 1
    assert inbox.next(0.0) == tmp_path / "a.jsonl"


def test_finish_loescht_landed_und_failed(tmp_path: Path):
    inbox = Inbox(tmp_path)
    inbox.prepare()
    for status in ("landed", "failed"):
        path = tmp_path / f"{status}.jsonl"
        path.write_bytes(b"x\n")
        inbox.finish(path, ImportResult(status, path.name, HASH, 1, "a/b"))
        assert not path.exists()
    assert list(inbox.known.iterdir()) == []


def test_finish_verschiebt_known_mit_suffix(tmp_path: Path):
    inbox = Inbox(tmp_path)
    inbox.prepare()
    known = ImportResult("known", "run.jsonl", HASH, 1, None)
    for n in range(3):
        path = tmp_path / "karte" / "run.jsonl"
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(b"%d\n" % n)
        inbox.finish(path, known)
        assert not path.exists()
    names = sorted(p.name for p in (inbox.known / "karte").iterdir())
    assert names == ["run-1.jsonl", "run-2.jsonl", "run.jsonl"]
    assert (inbox.known / "karte" / "run.jsonl").read_bytes() == b"0\n"
    assert (inbox.known / "karte" / "run-2.jsonl").read_bytes() == b"2\n"
