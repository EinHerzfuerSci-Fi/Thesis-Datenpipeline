"""Filter der Inbox (ADR 0012, D1) und Stillstand einer Datei (B2) mit Fake-Uhr."""

from pathlib import Path

import pytest

from pipeline.sd_import.files import Kind, Stability, classify, is_candidate, walk


@pytest.mark.parametrize(
    ("relative", "kind"),
    [
        ("run_0007.jsonl", Kind.CANDIDATE),
        ("karte1/run_0007.jsonl", Kind.CANDIDATE),
        ("RUN.JSONL", Kind.CANDIDATE),
        ("._run_0007.jsonl", Kind.IGNORED),
        (".DS_Store", Kind.IGNORED),
        (".versteckt/run.jsonl", Kind.IGNORED),
        ("known/run.jsonl", Kind.IGNORED),
        ("known/tief/run.jsonl", Kind.IGNORED),
        ("run.jsonl.part", Kind.IGNORED),
        ("run.part", Kind.IGNORED),
        ("run.txt", Kind.FOREIGN),
        ("karte1/known/run.jsonl", Kind.CANDIDATE),
        ("README", Kind.FOREIGN),
    ],
)
def test_einordnung(tmp_path: Path, relative: str, kind: Kind):
    path = tmp_path / relative
    assert classify(path, tmp_path) is kind
    assert is_candidate(path, tmp_path) is (kind is Kind.CANDIDATE)


def test_ohne_root_zaehlt_nur_der_name():
    assert classify(Path("/x/known/run.jsonl")) is Kind.CANDIDATE
    assert classify(Path("/x/._run.jsonl")) is Kind.IGNORED


def test_walk_laesst_versteckte_ordner_und_known_aus(tmp_path: Path):
    for name in [
        "b.jsonl",
        "a/x.jsonl",
        "a/.hidden/y.jsonl",
        "a/known/z.jsonl",
        "known/k.jsonl",
        ".tmp/t.jsonl",
        "c.txt",
    ]:
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_bytes(b"x\n")
    (tmp_path / "leer").mkdir()
    found = [p.relative_to(tmp_path).as_posix() for p in walk(tmp_path)]
    assert found == ["a/known/z.jsonl", "a/x.jsonl", "b.jsonl", "c.txt"]


def test_stillstand(tmp_path: Path):
    now = [0.0]
    stability = Stability(stable_s=10.0, clock=lambda: now[0])
    path = tmp_path / "f.jsonl"
    path.write_bytes(b"a\n")
    assert stability.ready(path) is False  # erstes Mal gesehen
    now[0] = 5.0
    assert stability.ready(path) is False
    now[0] = 10.0
    assert stability.ready(path) is True

    # Wächst die Datei, beginnt die Frist neu.
    with path.open("ab") as fp:
        fp.write(b"b\n")
    now[0] = 11.0
    assert stability.ready(path) is False
    now[0] = 20.9
    assert stability.ready(path) is False
    now[0] = 21.0
    assert stability.ready(path) is True

    stability.forget(path)
    assert stability.ready(path) is False


def test_stillstand_verschwundene_datei(tmp_path: Path):
    stability = Stability(stable_s=1.0, clock=lambda: 0.0)
    with pytest.raises(OSError):
        stability.ready(tmp_path / "weg.jsonl")
