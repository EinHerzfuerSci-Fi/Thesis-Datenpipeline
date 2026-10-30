"""Anlanden mit nachgebildeter DB: Savepoints, Halbieren, Ersatzzeile, Reihenfolge."""

import base64
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import psycopg
import pytest

from pipeline.common.raw_store import FALLBACK_PREFIX, RawMessage
from pipeline.sd_import import land as land_module
from pipeline.sd_import.land import (
    EMPTY_FILE_ERROR,
    AlreadyKnown,
    FallbackRejected,
    FileMeta,
    land_file,
)

IMPORTED = datetime(2026, 10, 20, 9, 0, tzinfo=UTC)
META = FileMeta("ab" * 32, "run.jsonl", "2026-10-20/abab_run.jsonl", IMPORTED)


@dataclass
class FakeDb:
    rows: list[RawMessage] = field(default_factory=list)
    imports: list[tuple] = field(default_factory=list)
    reject_payloads: set[str] = field(default_factory=set)
    reject_fallback: bool = False
    known_hashes: set[str] = field(default_factory=set)
    copies: int = 0


class FakeCursor:
    def __init__(self, row):
        self._row = row

    def fetchone(self):
        return self._row


class FakeConn:
    """Transaktionen wie psycopg: Was in einem gescheiterten Block geschrieben wurde,
    ist weg; der Fehler geht weiter."""

    def __init__(self, db: FakeDb) -> None:
        self.db = db
        self.depth = 0
        self.locks: list[int] = []

    @contextmanager
    def transaction(self) -> Iterator[None]:
        rows, imports = len(self.db.rows), len(self.db.imports)
        self.depth += 1
        try:
            yield
        except BaseException:
            del self.db.rows[rows:]
            del self.db.imports[imports:]
            raise
        finally:
            self.depth -= 1

    def execute(self, query: str, params: tuple = ()) -> FakeCursor:
        if query.startswith("SELECT pg_advisory_xact_lock"):
            self.locks.append(params[0])
            return FakeCursor(None)
        assert "INSERT INTO imports" in query
        assert self.depth == 1, "imports-Zeile gehört in die Transaktion"
        if params[0] in self.db.known_hashes:
            raise psycopg.errors.UniqueViolation("imports_file_hash_key")
        self.db.imports.append(params)
        return FakeCursor((len(self.db.imports),))


def fake_copy(conn: FakeConn, rows: Sequence[RawMessage]) -> int:
    db = conn.db
    db.copies += 1
    for row in rows:
        if row.payload in db.reject_payloads:
            raise psycopg.errors.CheckViolation("abgelehnt")
        if db.reject_fallback and (row.decode_note or "").startswith(FALLBACK_PREFIX):
            raise psycopg.errors.CheckViolation("Ersatzzeile")
    db.rows.extend(rows)
    return len(rows)


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch) -> FakeDb:
    monkeypatch.setattr(land_module, "copy_raw_messages", fake_copy)
    return FakeDb()


def land(db: FakeDb, path: Path, **kwargs):
    return land_file(FakeConn(db), path, META, **kwargs)  # ty: ignore[invalid-argument-type]


def write(tmp_path: Path, lines: list[str], tail: bytes = b"") -> Path:
    path = tmp_path / "run.jsonl"
    path.write_bytes("".join(f"{line}\n" for line in lines).encode() + tail)
    return path


def test_anlanden(db: FakeDb, tmp_path: Path):
    path = write(tmp_path, ["a", "", "b", " "], tail=b"c")
    landed = land(db, path, copy_block=2)
    assert landed.status == "landed"
    assert landed.import_id == 1
    assert (landed.count.lines_total, landed.count.lines, landed.count.skipped) == (
        5,
        3,
        2,
    )
    assert landed.fallbacks == 0
    assert db.imports == [
        ("ab" * 32, "run.jsonl", "2026-10-20/abab_run.jsonl", IMPORTED, "landed", 5, None)
    ]
    assert [(r.line_no, r.payload) for r in db.rows] == [(1, "a"), (3, "b"), (5, "c")]
    assert all(
        (r.ts_received, r.source, r.import_id, r.device_id, r.topic)
        == (IMPORTED, "sd", 1, None, None)
        for r in db.rows
    )
    assert db.copies == 2  # Blöcke zu 2 Zeilen


@pytest.mark.parametrize("data", [b"", b"\n\n", b"\x00" * 100, b"  \n"])
def test_leere_datei_wird_failed(db: FakeDb, tmp_path: Path, data: bytes):
    path = tmp_path / "leer.jsonl"
    path.write_bytes(data)
    landed = land(db, path)
    assert landed.status == "failed"
    assert landed.error == EMPTY_FILE_ERROR
    assert db.imports[0][4:] == ("failed", 0, EMPTY_FILE_ERROR)
    assert db.rows == []


def test_bekannter_hash_beim_schreiben(db: FakeDb, tmp_path: Path):
    db.known_hashes.add(META.file_hash)
    path = write(tmp_path, ["a"])
    with pytest.raises(AlreadyKnown):
        land(db, path)
    assert db.rows == []


def test_halbieren_bis_zur_zeile_und_ersatzzeile(db: FakeDb, tmp_path: Path):
    lines = [f"l{i}" for i in range(10)]
    db.reject_payloads.add("l6")
    path = write(tmp_path, lines)
    landed = land(db, path, copy_block=10)
    assert landed.status == "landed"
    assert landed.fallbacks == 1
    payloads = [r.payload for r in db.rows]
    assert payloads[:6] == lines[:6]
    assert payloads[7:] == lines[7:]
    fallback = db.rows[6]
    assert base64.b64decode(fallback.payload) == b"l6"
    assert fallback.line_no == 7
    assert (fallback.decode_note or "").startswith(FALLBACK_PREFIX)
    assert "CheckViolation" in (fallback.decode_note or "")


def test_mehrere_abgelehnte_zeilen_in_mehreren_bloecken(db: FakeDb, tmp_path: Path):
    lines = [f"l{i}" for i in range(25)]
    db.reject_payloads |= {"l0", "l13", "l24"}
    path = write(tmp_path, lines)
    landed = land(db, path, copy_block=10)
    assert landed.fallbacks == 3
    assert [r.line_no for r in db.rows] == list(range(1, 26))
    replaced = [
        r.line_no for r in db.rows if (r.decode_note or "").startswith(FALLBACK_PREFIX)
    ]
    assert replaced == [1, 14, 25]


def test_abgelehnte_ersatzzeile_rollt_alles_zurueck(db: FakeDb, tmp_path: Path):
    db.reject_payloads.add("l3")
    db.reject_fallback = True
    path = write(tmp_path, [f"l{i}" for i in range(5)])
    with pytest.raises(FallbackRejected) as caught:
        land(db, path, copy_block=2)
    assert caught.value.line_no == 4
    assert db.rows == []
    assert db.imports == []
