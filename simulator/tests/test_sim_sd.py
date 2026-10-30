"""SD-Ausgabe (``picosim.sd``): Dateien je Boot, Inhalt gleich den erzeugten Datensätzen,
SD-Störungen und erwarteter Import-Status, Determinismus."""

import hashlib
import json
from pathlib import Path

import pytest

from picosim.faults import DUPLICATE, JSON_INVALID, OK
from picosim.scenarios import SCENARIOS
from picosim.world import run_scenario

# Fester Start wie in conftest.py (2026-10-01 00:00:00 UTC).
START = 1_790_812_800.0


def run_with_sd(name: str, tmp_path: Path, **kwargs):
    manifest = run_scenario(
        SCENARIOS[name], seed=3, start=START, sd_dir=tmp_path / "sd", **kwargs
    )
    return manifest, tmp_path / "sd"


def test_eine_datei_je_boot_mit_allen_datensaetzen(tmp_path: Path):
    manifest, sd_dir = run_with_sd("reboot_mid_run", tmp_path)
    dev = next(iter(manifest.devices))
    files = [f for f in manifest.sd_files if f.dev == dev]
    assert [f.relative.as_posix() for f in files] == [
        f"{dev}/boot_0000.jsonl",
        f"{dev}/boot_0001.jsonl",
    ]
    # Jede erzeugte Pico-Nachricht steht genau einmal auf der Karte, in Reihenfolge.
    generated = [s.payload for s in manifest.generated if s.sender == dev]
    on_card = [line.payload for f in files for line in f.lines]
    assert on_card == generated
    for f in files:
        data = (sd_dir / f.relative).read_bytes()
        assert data == b"".join(line.payload + b"\n" for line in f.lines)
        assert [json.loads(line)["boot"] for line in data.splitlines()] == [f.boot] * len(
            f.lines
        )
    # Boot 0 endet im Neustart ohne Ende-Datensatz, Boot 1 vollständig.
    assert [f.expected_status() for f in files] == ["incomplete", "complete"]
    assert all(line.expect == OK for f in files for line in f.lines)
    assert manifest.to_json()["sd_files"][0]["expected_status"] == "incomplete"


def test_dateien_je_messreihe(tmp_path: Path):
    manifest, _ = run_with_sd("happy_path", tmp_path, sd_split="run")
    names = sorted(f.relative.name for f in manifest.sd_files)
    assert names == ["boot_0000.jsonl", "run_0000.jsonl"]
    run_file = next(f for f in manifest.sd_files if f.run == 0)
    assert all(line.record["run"] == 0 for line in run_file.lines)
    assert run_file.expected_status() == "complete"
    boot_file = next(f for f in manifest.sd_files if f.run is None)
    assert all(line.record.get("run") is None for line in boot_file.lines)


def test_sd_stoerungen(tmp_path: Path):
    manifest, sd_dir = run_with_sd("sd_power_loss", tmp_path)
    first, second = (p.dev for p in manifest.devices.values())
    by_path = {f.relative.as_posix(): f for f in manifest.sd_files}

    # Abgeschnittene letzte Zeile, dahinter ohne Zeilenumbruch der NUL-Block (Boot 0, Pico 0).
    cut = by_path[f"{first}/boot_0000.jsonl"]
    assert cut.truncated and cut.expected_status() == "incomplete"
    assert cut.lines[-1].expect == JSON_INVALID and cut.lines[-1].decode_note
    assert cut.skipped == 0
    data = (sd_dir / cut.relative).read_bytes()
    assert data.endswith(b"\x00" * 512)
    assert b"\n" not in data[-513:]
    with pytest.raises(ValueError):
        json.loads(data.rstrip(b"\x00").splitlines()[-1])
    assert cut.lines_total == len(cut.lines)

    # NUL-Block ohne Zeilenumbruch an der letzten Zeile (Boot 1, Pico 0): decode_note.
    tail = by_path[f"{first}/boot_0001.jsonl"]
    assert tail.lines[-1].decode_note and tail.lines[-1].expect == OK
    assert (sd_dir / tail.relative).read_bytes().endswith(b"}" + b"\x00" * 16)
    assert tail.expected_status() == "complete"

    # Frühere, kürzere Kopie und kaputte Zeile (Pico 1).
    earlier = by_path[f"earlier/{second}/boot_0000.jsonl"]
    full = by_path[f"{second}/boot_0000.jsonl"]
    assert len(earlier.lines) == 30
    assert [line.payload for line in earlier.lines] == [
        line.payload for line in full.lines[:30]
    ]
    assert all(line.expect == OK for line in earlier.lines if line.record is not None)
    # Die kaputte Zeile liegt in den ersten 30 Zeilen; ihr Fehler bleibt in beiden Kopien.
    assert all(
        line.expect == DUPLICATE for line in full.lines[:30] if line.record is not None
    )
    (garbage,) = [line for line in full.lines if line.record is None]
    assert garbage.expect == JSON_INVALID and garbage.decode_note
    assert garbage is not full.lines[-1]
    assert (sd_dir / full.relative).read_bytes().count(b"\xff\xfe") == 1
    assert (earlier.expected_status(), full.expected_status()) == (
        "incomplete",
        "complete",
    )
    # Die frühere Kopie steht vor der vollständigen: so werden sie importiert.
    assert manifest.sd_files.index(earlier) < manifest.sd_files.index(full)


def test_ende_nur_auf_der_karte(tmp_path: Path):
    manifest, _ = run_with_sd("lost_end_then_sd", tmp_path)
    (f,) = manifest.sd_files
    assert f.expected_status() == "complete"
    lost = {s.payload for s in manifest.lost}
    assert len(lost) == 2
    assert lost <= {line.payload for line in f.lines}


def test_deterministisch(tmp_path: Path):
    digests = []
    for n in range(2):
        _, sd_dir = run_with_sd("sd_power_loss", tmp_path / str(n))
        digests.append(
            sorted(
                (
                    p.relative_to(sd_dir).as_posix(),
                    hashlib.sha256(p.read_bytes()).hexdigest(),
                )
                for p in sd_dir.rglob("*.jsonl")
            )
        )
    assert digests[0] == digests[1]


def test_zeilen_entsprechen_dem_schema(tmp_path: Path, check_schema):
    """Mit Karte meldet tele.sd.state CONNECTED; jede Zeile bleibt spec-treu."""
    manifest, _ = run_with_sd("happy_path", tmp_path)
    dev = next(iter(manifest.devices))
    topic_of = {s.payload: s.topic for s in manifest.generated}
    for f in manifest.sd_files:
        for line in f.lines:
            assert check_schema(topic_of[line.payload], line.payload) == []
    tele = [
        line.record
        for f in manifest.sd_files
        for line in f.lines
        if line.record["k"] == "tele"
    ]
    assert tele and all(t["sd"]["state"] == "CONNECTED" for t in tele)
    assert dev


def test_ohne_sd_dir_keine_dateien(tmp_path: Path):
    manifest = run_scenario(SCENARIOS["sd_power_loss"], seed=3, start=START)
    assert manifest.sd_files == []
    assert list(tmp_path.iterdir()) == []
