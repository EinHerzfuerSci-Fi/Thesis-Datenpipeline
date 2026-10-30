"""Kern des SD-Importers (``import_file``) gegen die echte Rohdaten-DB als ``ingestor``
(plan-sd-import.md 11.3: Rechte, Anlanden, Leer, Bekannt, Absturz)."""

import hashlib
import stat
from datetime import UTC, datetime
from pathlib import Path

import psycopg
import pytest
from containers import RawDb

from picosim.scenarios import SCENARIOS
from picosim.world import run_scenario
from pipeline.sd_import import land as land_module
from pipeline.sd_import.archive import TMP_DIR, copy_hashing
from pipeline.sd_import.core import ImportResult, import_file
from pipeline.sd_import.land import EMPTY_FILE_ERROR

pytestmark = pytest.mark.integration

START = 1_790_812_800.0
IMPORTED = datetime(2026, 10, 20, 9, 0, tzinfo=UTC)


def pico_lines(name: str = "happy_path") -> list[bytes]:
    manifest = run_scenario(SCENARIOS[name], seed=0, start=START)
    return [s.payload for s in manifest.generated if s.sender != "laptop"]


def write_file(path: Path, lines: list[bytes], tail: bytes = b"") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"".join(line + b"\n" for line in lines) + tail)
    return path


@pytest.fixture
def archive(tmp_path: Path) -> Path:
    return tmp_path / "archive"


def archived(archive: Path, result: ImportResult) -> Path:
    assert result.archive_path is not None
    return archive / result.archive_path


def run_import(raw_db: RawDb, path: Path, archive: Path, **kwargs) -> ImportResult:
    with raw_db.connect("ingestor") as conn:
        return import_file(
            conn, path, archive_root=archive, now=lambda: IMPORTED, **kwargs
        )


def test_anlanden_als_ingestor(raw_db: RawDb, tmp_path: Path, archive: Path):
    lines = pico_lines()
    source = write_file(tmp_path / "inbox" / "run_0007.jsonl", lines)
    data = source.read_bytes()

    result = run_import(raw_db, source, archive)

    assert result.status == "landed"
    assert result.import_id == 1
    assert (result.lines_total, result.lines, result.skipped) == (len(lines),) * 2 + (0,)
    assert result.file_hash == hashlib.sha256(data).hexdigest()
    assert result.archive_path == f"2026-10-20/{result.file_hash[:12]}_run_0007.jsonl"
    # Archivdatei gleich der Quelle, schreibgeschützt; die Quelle bleibt.
    archived_file = archived(archive, result)
    assert archived_file.read_bytes() == data
    assert stat.S_IMODE(archived_file.stat().st_mode) == 0o444
    assert source.read_bytes() == data
    assert list((archive / TMP_DIR).iterdir()) == []

    with raw_db.connect() as conn:
        imports = conn.execute(
            "SELECT file_hash, file_name, archive_path, imported_at, status, lines_total,"
            " error FROM imports"
        ).fetchall()
        rows = conn.execute(
            "SELECT ts_received, source, topic, device_id, import_id, line_no, mqtt_dup,"
            " mqtt_retained, payload, decode_note FROM raw_messages ORDER BY line_no"
        ).fetchall()
    assert imports == [
        (
            result.file_hash,
            "run_0007.jsonl",
            result.archive_path,
            IMPORTED,
            "landed",
            len(lines),
            None,
        )
    ]
    assert len(rows) == len(lines)
    for line_no, (
        ts,
        source_,
        topic,
        device,
        import_id,
        no,
        dup,
        ret,
        payload,
        note,
    ) in enumerate(rows, start=1):
        assert (ts, source_, topic, device, import_id, no, dup, ret, note) == (
            IMPORTED,
            "sd",
            None,
            None,
            1,
            line_no,
            None,
            None,
            None,
        )
        assert payload.encode() == lines[line_no - 1]


def test_uebersprungene_zeilen_und_decode_note(
    raw_db: RawDb, tmp_path: Path, archive: Path
):
    lines = pico_lines()[:5]
    source = write_file(
        tmp_path / "x.jsonl", [*lines, b"", b"   "], tail=lines[0][:20] + b"\x00" * 8
    )
    result = run_import(raw_db, source, archive)
    assert (result.lines_total, result.lines, result.skipped, result.decode_notes) == (
        8,
        6,
        2,
        1,
    )
    with raw_db.connect() as conn:
        last = conn.execute(
            "SELECT line_no, payload, decode_note FROM raw_messages ORDER BY line_no DESC"
            " LIMIT 1"
        ).fetchone()
    assert last == (8, lines[0][:20].decode(), "8 NUL-Bytes entfernt")
    assert raw_db.scalar("SELECT lines_total FROM imports") == 8


@pytest.mark.parametrize(
    "data", [b"", b"\n\n", b"\x00" * 64], ids=["0-byte", "leer", "nul"]
)
def test_leere_datei(raw_db: RawDb, tmp_path: Path, archive: Path, data: bytes):
    source = tmp_path / "boot_0003.jsonl"
    source.write_bytes(data)
    result = run_import(raw_db, source, archive)
    assert result.status == "failed"
    assert result.error == EMPTY_FILE_ERROR
    assert result.import_id == 1
    assert archived(archive, result).exists()
    with raw_db.connect() as conn:
        assert conn.execute(
            "SELECT status, lines_total, error FROM imports"
        ).fetchall() == [("failed", 0, EMPTY_FILE_ERROR)]
    assert raw_db.scalar("SELECT count(*) FROM raw_messages") == 0

    # Eine zweite Datei mit demselben Inhalt (bei 0 Byte: alle) ist bekannt (ADR 0012, D3).
    second = tmp_path / "boot_0004.jsonl"
    second.write_bytes(data)
    again = run_import(raw_db, second, archive)
    assert (again.status, again.import_id) == ("known", 1)
    assert raw_db.scalar("SELECT count(*) FROM imports") == 1


def test_bekannte_datei_auch_unter_anderem_namen(
    raw_db: RawDb, tmp_path: Path, archive: Path
):
    lines = pico_lines()
    first = run_import(raw_db, write_file(tmp_path / "a" / "run.jsonl", lines), archive)
    assert first.status == "landed"
    second = run_import(
        raw_db, write_file(tmp_path / "b" / "kopie.jsonl", lines), archive
    )
    assert second.status == "known"
    assert second.import_id == first.import_id
    assert second.archive_path is None
    assert raw_db.scalar("SELECT count(*) FROM imports") == 1
    assert raw_db.scalar("SELECT count(*) FROM raw_messages") == len(lines)
    # Keine zweite Archivdatei, keine Reste in .tmp.
    files = [p for p in archive.rglob("*") if p.is_file()]
    assert files == [archived(archive, first)]


def test_absturz_nach_dem_archivieren(raw_db: RawDb, tmp_path: Path, archive: Path):
    """Erster Versuch brach nach dem Archivieren ab: Die Archivdatei wird wiederverwendet."""
    lines = pico_lines()
    source = write_file(tmp_path / "run.jsonl", lines)
    staged = copy_hashing(source, archive)
    relative = Path("2026-10-20") / f"{staged.digest[:12]}_run.jsonl"
    committed = staged.commit(relative)
    inode = committed.stat().st_ino

    result = run_import(raw_db, source, archive)
    assert result.status == "landed"
    assert archived(archive, result) == committed
    assert committed.stat().st_ino == inode
    assert list((archive / TMP_DIR).iterdir()) == []
    assert raw_db.scalar("SELECT count(*) FROM raw_messages") == len(lines)


def test_absturz_vor_dem_commit(
    raw_db: RawDb, tmp_path: Path, archive: Path, monkeypatch: pytest.MonkeyPatch
):
    """Die Verbindung bricht mitten im Schreiben ab: nichts in der DB, Archivdatei bleibt;
    der nächste Versuch findet sie wieder und schreibt genau einen Import."""
    lines = pico_lines()
    source = write_file(tmp_path / "run.jsonl", lines)
    real_copy = land_module.copy_raw_messages
    calls = {"n": 0}

    def flaky_copy(conn, rows):
        calls["n"] += 1
        if calls["n"] == 1:
            conn.close()
            raise psycopg.OperationalError
        return real_copy(conn, rows)

    monkeypatch.setattr(land_module, "copy_raw_messages", flaky_copy)
    with raw_db.connect("ingestor") as conn, pytest.raises(psycopg.OperationalError):
        import_file(conn, source, archive_root=archive, now=lambda: IMPORTED)
    assert raw_db.scalar("SELECT count(*) FROM imports") == 0
    assert raw_db.scalar("SELECT count(*) FROM raw_messages") == 0
    files = [p for p in archive.rglob("*.jsonl") if p.is_file()]
    assert len(files) == 1
    assert list((archive / TMP_DIR).iterdir()) == []

    monkeypatch.setattr(land_module, "copy_raw_messages", real_copy)
    result = run_import(raw_db, source, archive)
    assert result.status == "landed"
    assert archived(archive, result) == files[0]
    assert raw_db.scalar("SELECT count(*) FROM imports") == 1
    assert raw_db.scalar("SELECT count(*) FROM raw_messages") == len(lines)


def test_ersatzzeile_in_der_echten_db(raw_db: RawDb, tmp_path: Path, archive: Path):
    """Nach decode_payload lehnt die DB nichts mehr ab; der Weg über fallback_message wird
    mit einer Zeile geprüft, die raw_store selbst nicht mehr abfangen kann (zu lang für
    device_id gibt es bei SD nicht): Hier nur, dass eine normale Datei keine Ersatzzeile
    braucht."""
    result = run_import(
        raw_db, write_file(tmp_path / "r.jsonl", pico_lines()[:3]), archive
    )
    assert result.fallbacks == 0
    assert (
        raw_db.scalar("SELECT count(*) FROM raw_messages WHERE decode_note IS NOT NULL")
        == 0
    )


def test_ingestor_darf_imports_nicht_aendern(
    raw_db: RawDb, tmp_path: Path, archive: Path
):
    run_import(raw_db, write_file(tmp_path / "r.jsonl", pico_lines()[:3]), archive)
    with (
        pytest.raises(psycopg.errors.InsufficientPrivilege),
        raw_db.connect("ingestor") as conn,
    ):
        conn.execute("UPDATE imports SET status = 'complete'")
