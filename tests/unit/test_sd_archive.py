"""Archiv (ADR 0012, C1, C3): Pfad, atomare Kopie, Schreibschutz, Wiederverwendung."""

import hashlib
import stat
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from pipeline.sd_import.archive import (
    TMP_DIR,
    ArchiveConflict,
    UnreadableSource,
    archive_path,
    clean_tmp,
    copy_hashing,
    hash_file,
)

DIGEST = "3f9a0c1b2d4e" + "0" * 52


def test_archivpfad_datum_utc_und_praefix():
    # 23:30 in UTC+2 ist 21:30 UTC, also derselbe Tag; 01:30 UTC+2 ist der Vortag in UTC.
    plus_two = timezone(timedelta(hours=2))
    late = datetime(2026, 10, 20, 23, 30, tzinfo=plus_two)
    early = datetime(2026, 10, 21, 1, 30, tzinfo=plus_two)
    assert archive_path(late, DIGEST, "run_0007.jsonl") == Path(
        "2026-10-20/3f9a0c1b2d4e_run_0007.jsonl"
    )
    assert archive_path(early, DIGEST, "x.jsonl").parts[0] == "2026-10-20"
    assert archive_path(early, DIGEST, "x.jsonl", prefix_len=4).name == "3f9a_x.jsonl"


def test_kopieren_hashen_und_festschreiben(tmp_path: Path):
    source = tmp_path / "quelle.jsonl"
    data = b'{"a":1}\n' * 1000
    source.write_bytes(data)
    archive = tmp_path / "archiv"

    staged = copy_hashing(source, archive, block_size=100)
    assert staged.digest == hashlib.sha256(data).hexdigest()
    assert staged.size == len(data)
    assert staged.tmp.parent == archive / TMP_DIR
    assert staged.tmp.read_bytes() == data

    target = staged.commit(Path("2026-10-20") / "abc_quelle.jsonl")
    assert target == archive / "2026-10-20" / "abc_quelle.jsonl"
    assert target.read_bytes() == data
    assert stat.S_IMODE(target.stat().st_mode) == 0o444
    assert not staged.tmp.exists()
    # Die Quelle bleibt unverändert (C4).
    assert source.read_bytes() == data


def test_vorhandene_datei_mit_gleichem_inhalt_wird_wiederverwendet(tmp_path: Path):
    source = tmp_path / "q.jsonl"
    source.write_bytes(b"x\n")
    archive = tmp_path / "archiv"
    first = copy_hashing(source, archive).commit(Path("d/a_q.jsonl"))
    before = first.stat().st_ino
    second = copy_hashing(source, archive)
    assert second.commit(Path("d/a_q.jsonl")) == first
    assert first.stat().st_ino == before
    assert not second.tmp.exists()
    assert list((archive / TMP_DIR).iterdir()) == []


def test_vorhandene_datei_mit_anderem_inhalt_ist_konflikt(tmp_path: Path):
    archive = tmp_path / "archiv"
    (archive / "d").mkdir(parents=True)
    (archive / "d" / "a_q.jsonl").write_bytes(b"anders\n")
    source = tmp_path / "q.jsonl"
    source.write_bytes(b"x\n")
    staged = copy_hashing(source, archive)
    with pytest.raises(ArchiveConflict):
        staged.commit(Path("d/a_q.jsonl"))
    assert not staged.tmp.exists()
    assert (archive / "d" / "a_q.jsonl").read_bytes() == b"anders\n"


def test_discard(tmp_path: Path):
    source = tmp_path / "q.jsonl"
    source.write_bytes(b"x\n")
    staged = copy_hashing(source, tmp_path / "archiv")
    assert staged.tmp.exists()
    staged.discard()
    assert not staged.tmp.exists()
    staged.discard()  # zweimal ist harmlos


def test_unlesbare_quelle(tmp_path: Path):
    with pytest.raises(UnreadableSource):
        copy_hashing(tmp_path / "fehlt.jsonl", tmp_path / "archiv")
    assert not (tmp_path / "archiv" / TMP_DIR).exists() or not list(
        (tmp_path / "archiv" / TMP_DIR).iterdir()
    )


def test_leere_datei_hat_den_bekannten_hash(tmp_path: Path):
    source = tmp_path / "leer.jsonl"
    source.write_bytes(b"")
    staged = copy_hashing(source, tmp_path / "archiv")
    assert staged.digest == hashlib.sha256(b"").hexdigest()
    assert staged.size == 0
    assert hash_file(staged.tmp) == staged.digest


def test_clean_tmp(tmp_path: Path):
    archive = tmp_path / "archiv"
    assert clean_tmp(archive) == 0
    (archive / TMP_DIR / "rest1").write_bytes(b"x")
    (archive / TMP_DIR / "rest2").write_bytes(b"y")
    assert clean_tmp(archive) == 2
    assert list((archive / TMP_DIR).iterdir()) == []
