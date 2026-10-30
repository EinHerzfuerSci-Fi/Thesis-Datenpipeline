"""Der Dienst ``sd-importer`` als Subprozess (plan-sd-import.md 11.3: Inbox, Polling,
DB-Ausfall, Stopp) und der gleichzeitige Import derselben Datei (Gleichzeitig)."""

import hashlib
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from containers import RawDb, free_port
from services import Service, launch, wait_until

from picosim.scenarios import SCENARIOS
from picosim.world import run_scenario
from pipeline.sd_import import core as core_module
from pipeline.sd_import.archive import TMP_DIR
from pipeline.sd_import.core import import_file

pytestmark = pytest.mark.integration

START = 1_790_812_800.0


def pico_lines(name: str = "happy_path") -> list[bytes]:
    manifest = run_scenario(SCENARIOS[name], seed=0, start=START)
    return [s.payload for s in manifest.generated if s.sender != "laptop"]


def content(lines: list[bytes]) -> bytes:
    return b"".join(line + b"\n" for line in lines)


@pytest.fixture
def dirs(tmp_path: Path) -> tuple[Path, Path]:
    inbox, archive = tmp_path / "inbox", tmp_path / "archive"
    inbox.mkdir()
    return inbox, archive


@pytest.fixture
def start_importer(raw_db: RawDb, tmp_path: Path) -> Iterator[Callable[..., Service]]:
    started: list[Service] = []

    def start(inbox: Path, archive: Path, *extra: str) -> Service:
        port = free_port()
        env = raw_db.env("ingestor") | {"METRICS_PORT": str(port)}
        log_path = tmp_path / f"sd-importer-{len(started)}.jsonl"
        args = [
            "serve",
            "--inbox",
            str(inbox),
            "--archive",
            str(archive),
            "--stable-s",
            "1",
            "--poll-s",
            "1",
            *extra,
        ]
        service = launch("pipeline.sd_import", env, log_path, port, args)
        started.append(service)
        return service

    yield start
    for service in started:
        if service.proc.poll() is None:
            service.kill()


def imports(raw_db: RawDb) -> list[tuple]:
    with raw_db.connect() as conn:
        return conn.execute(
            "SELECT file_name, status, lines_total FROM imports ORDER BY import_id"
        ).fetchall()


def wait_started(service: Service) -> None:
    wait_until(
        lambda: any(e["msg"] == "Dienst gestartet" for e in service.logs()),
        what="Dienst gestartet",
    )
    time.sleep(0.3)  # Observer läuft an


def test_inbox_part_umbenennen_und_langsam_schreiben(raw_db: RawDb, dirs, start_importer):
    inbox, archive = dirs
    lines = pico_lines()
    service = start_importer(inbox, archive)
    wait_started(service)

    # 1. Als .part kopiert: wird ignoriert, bis sie umbenannt ist.
    part = inbox / "run_0007.jsonl.part"
    part.write_bytes(content(lines))
    time.sleep(2.5)
    assert imports(raw_db) == []
    part.rename(inbox / "run_0007.jsonl")
    wait_until(lambda: imports(raw_db) == [("run_0007.jsonl", "landed", len(lines))])
    wait_until(lambda: not (inbox / "run_0007.jsonl").exists(), what="aus Inbox gelöscht")
    assert raw_db.scalar("SELECT count(*) FROM raw_messages") == len(lines)

    # 2. Langsam geschrieben: erst nach dem Stillstand, dann vollständig.
    slow = inbox / "slow.jsonl"
    other = pico_lines("manual_stop")
    with slow.open("wb") as fp:
        for chunk_start in range(0, len(other), 10):
            fp.write(content(other[chunk_start : chunk_start + 10]))
            fp.flush()
            time.sleep(0.25)
    wait_until(lambda: len(imports(raw_db)) == 2, what="zweite Datei")
    assert imports(raw_db)[1] == ("slow.jsonl", "landed", len(other))
    assert raw_db.scalar("SELECT count(*) FROM raw_messages WHERE import_id = 2") == len(
        other
    )

    # 3. Dieselbe Datei noch einmal: bekannt, nach known/.
    (inbox / "karte").mkdir()
    (inbox / "karte" / "kopie.jsonl").write_bytes(content(lines))
    moved = inbox / "known" / "karte" / "kopie.jsonl"
    wait_until(moved.exists, what="known/")
    assert len(imports(raw_db)) == 2

    # 4. Leere Datei: failed, gelöscht; fremde Datei bleibt mit einer WARNING.
    (inbox / "leer.jsonl").write_bytes(b"")
    (inbox / "notiz.txt").write_bytes(b"x")
    wait_until(lambda: len(imports(raw_db)) == 3, what="leere Datei")
    assert imports(raw_db)[2] == ("leer.jsonl", "failed", 0)
    wait_until(lambda: not (inbox / "leer.jsonl").exists())
    time.sleep(2.5)
    assert (inbox / "notiz.txt").exists()

    assert service.metric('pipeline_sd_imports_total{status="landed"}') == 2
    assert service.metric('pipeline_sd_imports_total{status="known"}') == 1
    assert service.metric('pipeline_sd_imports_total{status="failed"}') == 1
    assert service.metric("pipeline_sd_lines_total") == len(lines) + len(other)
    assert service.metric("pipeline_sd_inbox_files") == 0
    assert service.stop() == 0
    logs = service.logs()
    warned = [e for e in logs if e["msg"].startswith("Andere Datei")]
    assert [e["ctx"]["file_name"] for e in warned] == ["notiz.txt"]
    assert sum(e["msg"] == "Datei angelandet" for e in logs) == 2
    assert any(e["msg"] == "Datei bekannt, nach known/ verschoben" for e in logs)
    assert any(e["msg"] == "Datei leer" and e["level"] == "ERROR" for e in logs)
    assert list((archive / TMP_DIR).iterdir()) == []


def test_polling_ohne_ereignisse(raw_db: RawDb, dirs, start_importer):
    inbox, archive = dirs
    lines = pico_lines()
    service = start_importer(inbox, archive, "--no-events")
    wait_started(service)
    (inbox / "run.jsonl").write_bytes(content(lines))
    wait_until(lambda: imports(raw_db) == [("run.jsonl", "landed", len(lines))])
    assert service.stop() == 0


def test_gleichzeitiger_import(raw_db: RawDb, dirs, monkeypatch: pytest.MonkeyPatch):
    """CLI und Dienst auf derselben Datei: Beide archivieren, nur einer schreibt; der
    andere sieht die UniqueViolation und meldet ``known`` (ADR 0012, A1)."""
    inbox, archive = dirs
    lines = pico_lines()
    source = inbox / "run.jsonl"
    source.write_bytes(content(lines))
    barrier = threading.Barrier(2, timeout=20)
    real_find = core_module.find_import

    def find_then_wait(conn, file_hash):
        earlier = real_find(conn, file_hash)
        if earlier is None:
            barrier.wait()
        return earlier

    monkeypatch.setattr(core_module, "find_import", find_then_wait)
    results = {}

    def run(name: str) -> None:
        with raw_db.connect("ingestor") as conn:
            results[name] = import_file(conn, source, archive_root=archive)

    threads = [threading.Thread(target=run, args=(n,)) for n in ("a", "b")]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    statuses = sorted(r.status for r in results.values())
    assert statuses == ["known", "landed"]
    assert len(imports(raw_db)) == 1
    assert raw_db.scalar("SELECT count(*) FROM raw_messages") == len(lines)
    files = [p for p in archive.rglob("*.jsonl") if p.is_file()]
    assert len(files) == 1
    assert hashlib.sha256(files[0].read_bytes()).hexdigest() == results["a"].file_hash


def test_db_ausfall(raw_db: RawDb, dirs, start_importer):
    inbox, archive = dirs
    lines = pico_lines()
    service = start_importer(inbox, archive)
    wait_started(service)
    raw_db.pause()
    try:
        (inbox / "run.jsonl").write_bytes(content(lines))
        wait_until(
            lambda: any(e["msg"] == "Verbindung verloren" for e in service.logs()),
            timeout_s=30,
            what="Ausfall erkannt",
        )
    finally:
        raw_db.unpause()
    wait_until(
        lambda: imports(raw_db) == [("run.jsonl", "landed", len(lines))],
        timeout_s=60,
        what="nach dem Ausfall importiert",
    )
    assert raw_db.scalar("SELECT count(*) FROM raw_messages") == len(lines)
    assert service.metric('pipeline_db_outages_total{database="raw"}') == 1
    assert service.metric('pipeline_db_connected{database="raw"}') == 1
    assert service.stop() == 0
    assert any(e["msg"] == "Verbindung wieder da" for e in service.logs())


def test_stopp_waehrend_eines_grossen_imports(raw_db: RawDb, dirs, start_importer):
    inbox, archive = dirs
    base = pico_lines()
    lines = base * (120_000 // len(base))
    source = inbox / "gross.jsonl"
    source.write_bytes(content(lines))
    service = start_importer(inbox, archive)
    wait_until(
        lambda: any(e["msg"] == "Datei erkannt" for e in service.logs()),
        timeout_s=30,
        what="Import begonnen",
    )
    assert service.stop(timeout_s=30) == 0
    rows = raw_db.scalar("SELECT count(*) FROM raw_messages")
    done = imports(raw_db)
    if done:
        # Der Import wurde innerhalb der Frist beendet: vollständig, Datei weg.
        assert done == [("gross.jsonl", "landed", len(lines))]
        assert rows == len(lines)
        assert not source.exists()
    else:
        # Abgebrochen: nichts in der DB, Datei bleibt, Archivdatei für den nächsten Versuch.
        assert rows == 0
        assert source.exists()
        assert any(e["msg"].startswith("Frist beim Beenden") for e in service.logs())
    assert list((archive / TMP_DIR).iterdir()) == []
