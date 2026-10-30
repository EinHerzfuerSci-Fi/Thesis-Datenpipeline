"""Abbildung (plan-processor.md 5.2, 5.3) ohne DB und ohne Duplikaterkennung.

Orakel sind die picosim-Szenarien: Zeilen je Tabelle passen zu den gesendeten
Nachrichten, Messreihen und Boots zur Wahrheit im Manifest, die Fehler der Abbildung zu
den erwarteten Ergebnissen. Kopien (``duplicate`` bzw. ``conflict`` mit gleichem
Schlüssel) erkennt erst die Duplikaterkennung (Schritt 5); sie werden hier übersprungen.
"""

import json
from collections import Counter
from dataclasses import replace
from datetime import timedelta

import pytest
from processing_helpers import DEV, TS, process, rows, scenario, sd_row

from pipeline.processing import mapping as mapping_module
from pipeline.processing.keys import BootRef, RunRef
from pipeline.processing.mapping import map_message
from pipeline.processing.parse import Parsed, parse
from pipeline.processing.state import BootState, Cache, Overlay, RunState

MAPPING_CODES = {"run_boot_mismatch", "ds18b20_rom_mismatch"}

CLEAN = [
    "happy_path",
    "session_three_picos",
    "manual_stop",
    "gain_regulation",
    "gated_capture",
    "scatter_split",
    "command_rejections",
    "reboot_mid_run",
    "unsynced_start",
    "device_start",
    "alerts_and_errors",
]


def _relevant(name):
    """Gesendete Nachrichten ohne die Kopien, die erst die Duplikaterkennung einordnet."""
    result = []
    for sent, raw in rows(scenario(name)):
        e = sent.expect
        if e.result == "duplicate":
            continue
        if e.result == "conflict" and json.loads(sent.payload)["k"] not in {
            "info",
            "run",
        }:
            continue
        result.append((sent, raw))
    return result


@pytest.mark.parametrize("name", [*CLEAN, "mqtt_outage", "garbage", "mapping_rules"])
def test_ergebnisse_wie_im_manifest(name):
    pairs = _relevant(name)
    results, _ = process([raw for _, raw in pairs])
    for (sent, _raw), effects in zip(pairs, results, strict=True):
        o, e = effects.outcome, sent.expect
        if e.code in MAPPING_CODES:
            assert (o.result, o.error_stage, o.error_code) == ("error", "mapping", e.code)
        elif e.result == "conflict":  # zweite info bzw. Start/Ende derselben Quelle (O5)
            assert o.result == "conflict", sent
            assert o.duplicate_of is not None
        elif e.result in {"ok", "duplicate"} or e.stage == "db":
            # db: lehnt erst die Datenbank ab (Schritt 6)
            assert o.result == "ok", (sent, o)


@pytest.mark.parametrize("name", CLEAN)
def test_zeilen_und_messreihen_wie_im_manifest(name):
    manifest = scenario(name)
    _, overlay = process([raw for _, raw in rows(manifest)])
    tables = Counter(row.table for row in overlay.rows)
    sent = manifest.messages(sent=True)
    kinds = Counter(m["k"] for m in sent)
    assert tables["measurements"] == kinds["data"]
    assert tables["tcs_captures"] == sum(
        len(m["m"]["tcs3448"] or ()) for m in sent if m["k"] == "data"
    )
    starts = [m for m in sent if m["k"] == "run" and m["ev"] == "start"]
    assert tables["run_captures"] == sum(
        len(m["cfg"]["capture"]["captures"]) for m in starts
    )
    assert tables["telemetry"] == kinds["tele"]
    assert tables["logs"] == kinds["log"]
    assert tables["command_acks"] == kinds["ack"]
    assert tables["commands"] == kinds["cmd"]
    assert tables["run_tags"] == kinds["tag"]
    assert tables["device_status"] == sum(
        1 for s in manifest.sent if s.topic.endswith("/status")
    )
    for dev, truth in manifest.devices.items():
        assert dev in overlay.devices
        for boot in truth.boots:
            state = overlay.boot(BootRef(dev, boot.boot))
            assert state is not None and not state.is_placeholder
        for run in truth.runs:
            state = overlay.run(RunRef(dev, run.run))
            assert state is not None and not state.is_placeholder
            assert state.boot_id == run.boot
            assert state.start is not None
            assert state.start["profile"] == run.profile
            finished = run.end_reason is not None
            assert state.state == ("finished" if finished else "running")
            if finished:
                assert state.end is not None
                assert (state.end["n_data"], state.end["end_reason"]) == (
                    run.n_data,
                    run.end_reason,
                )
    events = [(e.old_state, e.new_state, e.trigger) for e in overlay.events]
    starts = sum(len(t.runs) for t in manifest.devices.values())
    assert events.count((None, "running", "run_start")) == starts


def test_platzhalter_und_spaeter_start():
    """mqtt_outage: Pico 1 sendet rückwärts nach (Ende vor Daten vor Start), bei Pico 2
    geht der Start verloren."""
    manifest = scenario("mqtt_outage")
    _, overlay = process([raw for _, raw in _relevant("mqtt_outage")])
    _steady, backwards, lossy = manifest.devices
    (run,) = manifest.devices[backwards].runs
    state = overlay.run(RunRef(backwards, run.run))
    assert state is not None
    assert (state.is_placeholder, state.state) == (False, "finished")
    events = [
        (e.old_state, e.new_state, e.trigger)
        for e in overlay.events
        if e.device_id == backwards
    ]
    assert events == [
        ("running", "finished", "run_end"),
        ("finished", "finished", "run_start"),
    ]
    first = manifest.devices[lossy].runs[0]
    placeholder = overlay.run(RunRef(lossy, first.run))
    assert placeholder is not None
    assert (placeholder.is_placeholder, placeholder.state) == (True, "finished")
    second = overlay.run(RunRef(lossy, manifest.devices[lossy].runs[1].run))
    assert second is not None and second.state == "running"


def test_zweite_quelle_ist_superseded():
    manifest = scenario("happy_path")
    mqtt = [raw for _, raw in rows(manifest)]
    sd = [
        sd_row(s.payload, 1000 + i)
        for i, s in enumerate(manifest.sent)
        if not s.topic.endswith("/status")
        and json.loads(s.payload)["k"] in {"info", "run", "data"}
    ]
    results, overlay = process(mqtt + sd)
    sd_results = Counter(
        (json.loads(r.payload)["k"], e.outcome.result)
        for r, e in zip(sd, results[len(mqtt) :], strict=True)
    )
    assert sd_results[("info", "superseded")] == 1
    assert sd_results[("run", "superseded")] == 2
    data = [r for r in overlay.rows if r.table == "measurements"]
    assert Counter(r.values["source"] for r in data) == {"mqtt": 30, "sd": 30}


def test_zweite_info_derselben_quelle_ist_conflict():
    manifest = scenario("mapping_rules")
    pairs = _relevant("mapping_rules")
    results, _ = process([raw for _, raw in pairs])
    infos = [
        (raw, effects.outcome)
        for (_sent, raw), effects in zip(pairs, results, strict=True)
        if (raw.topic or "").endswith("/info")
    ]
    (first, ok), (_second, conflict), (_after_reboot, ok_again) = infos
    assert (ok.result, conflict.result, ok_again.result) == ("ok", "conflict", "ok")
    assert conflict.duplicate_of == first.id
    assert len(manifest.devices) == 1


def test_fehler_hinterlaesst_nichts():
    overlay = Overlay(Cache())
    overlay.cache.runs[RunRef(DEV, 5)] = RunState(DEV, 5, 0, TS, is_placeholder=False)
    payload = {
        "v": 2,
        "k": "log",
        "dev": DEV,
        "fw": "0.3.0",
        "boot": 1,
        "run": 5,
        "seq": 0,
        "up": 1.0,
        "ts": None,
        "lvl": "info",
        "module": "main",
        "msg": "x",
        "ctx": None,
    }
    parsed = parse(sd_row(json.dumps(payload), 1))
    assert isinstance(parsed, Parsed)
    effects = map_message(parsed, overlay)
    assert effects.outcome.error_code == "run_boot_mismatch"
    assert (effects.devices, effects.boots, effects.runs, effects.rows) == (
        {},
        [],
        [],
        [],
    )


def _first_with_up(raws):
    """Erste Nachricht mit Pico-Kopf (status hat keinen)."""
    return next(r for r in raws if not (r.topic or "").endswith("/status"))


def test_anker_vom_ersten_kontakt():
    manifest = scenario("unsynced_start")
    raws = [raw for _, raw in rows(manifest)]
    _, overlay = process(raws)
    (dev,) = manifest.devices
    boot = overlay.boot(BootRef(dev, 0))
    assert boot is not None and not boot.is_placeholder
    first = _first_with_up(raws)
    up = json.loads(first.payload)["up"]
    assert boot.created_at == first.ts_received
    assert boot.ts_anchor == first.ts_received - timedelta(milliseconds=round(up * 1000))


def test_info_fuellt_platzhalter_ohne_anker_zu_aendern():
    manifest = scenario("happy_path")
    raws = [raw for _, raw in rows(manifest)]
    info = next(r for r in raws if (r.topic or "").endswith("/info"))
    others = [r for r in raws if r is not info]
    _, overlay = process([*others, replace(info, id=9999)])
    (dev,) = manifest.devices
    boot = overlay.boot(BootRef(dev, 0))
    assert boot is not None and not boot.is_placeholder
    first = _first_with_up(others)
    up = json.loads(first.payload)["up"]
    assert boot.created_at == first.ts_received
    assert boot.ts_anchor == first.ts_received - timedelta(milliseconds=round(up * 1000))
    assert boot.info is not None and boot.info["fw"] == "0.3.0-sim"
    assert boot.info_raw_id == 9999


def test_unbekannte_session_und_unbekannter_pico():
    manifest = scenario("mapping_rules")
    _, overlay = process([raw for _, raw in _relevant("mapping_rules")])
    (cmd,) = [m for m in manifest.messages("cmd", sent=True) if m["session"] is not None]
    session = overlay.session(cmd["session"])
    assert session is not None and session.is_placeholder
    (note,) = manifest.messages("annotation", sent=True)
    assert note["dev"] in overlay.devices
    assert overlay.devices[note["dev"]] > min(overlay.devices.values())


def test_sd_zeilen_eines_unbekannten_boots():
    """Ein Boot, der zuerst per SD auftaucht: Platzhalter und Anker aus der SD-Zeile."""
    manifest = scenario("happy_path")
    data = [s for s in manifest.sent if s.topic.endswith("/data")]
    raws = [sd_row(s.payload, i) for i, s in enumerate(data, start=1)]
    _, overlay = process(raws)
    (dev,) = manifest.devices
    boot = overlay.boot(BootRef(dev, 0))
    assert boot is not None and boot.is_placeholder
    run = overlay.run(RunRef(dev, 0))
    assert run is not None and run.is_placeholder and run.state == "running"
    assert {r.values["source"] for r in overlay.rows} == {"sd"}


def test_unerwartete_ausnahme(monkeypatch, caplog):
    def broken(_tx, _record):
        raise KeyError("x")

    monkeypatch.setattr(mapping_module, "map_tele", broken)
    manifest = scenario("happy_path")
    tele = next(raw for _, raw in rows(manifest) if (raw.topic or "").endswith("/tele"))
    parsed = parse(tele)
    assert isinstance(parsed, Parsed)
    effects = map_message(parsed, Overlay(Cache()))
    o = effects.outcome
    assert (o.result, o.error_stage, o.error_code) == (
        "error",
        "mapping",
        "builtins.KeyError",
    )
    assert any(r.levelname == "ERROR" and r.exc_info for r in caplog.records)


def test_bekannter_boot_aus_dem_cache():
    """Nach einem Neustart des processor kommt der Boot aus der DB: kein neuer Platzhalter,
    Anker aus dem Cache."""
    manifest = scenario("happy_path")
    (dev,) = manifest.devices
    anchor = TS
    cache = Cache(devices={dev})
    cache.boots[BootRef(dev, 0)] = BootState(dev, 0, TS, anchor, is_placeholder=True)
    tele = next(raw for _, raw in rows(manifest) if (raw.topic or "").endswith("/tele"))
    parsed = parse(tele)
    assert isinstance(parsed, Parsed)
    effects = map_message(parsed, Overlay(cache))
    assert (effects.devices, effects.boots) == ({}, [])
    (row,) = effects.rows
    up = json.loads(tele.payload)["up"]
    if row.values["ts_quality"] == "estimated":
        assert row.values["ts_device"] > anchor
    assert row.values["uptime_ms"] == round(up * 1000)


def test_schritte_und_gated_aus_dem_profil():
    _, overlay = process([raw for _, raw in rows(scenario("gated_capture"))])
    steps = [r.values for r in overlay.rows if r.table == "run_captures"]
    assert [(v["capture_idx"], v["ill"], v["delay_ms"]) for v in steps] == [
        (0, "dark", 0),
        (1, "blue", 0),
        (2, "blue", 10),
        (3, "vis", 10),
    ]
    captures = [r.values for r in overlay.rows if r.table == "tcs_captures"]
    assert captures
    assert all(c["gated"] == (c["capture_idx"] >= 2) for c in captures)
