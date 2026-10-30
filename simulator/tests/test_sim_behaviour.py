"""Verhalten der Picos in den Szenarien: Befehle, Messreihen, Neustart, Uhr."""

import json
import random
from collections.abc import Callable
from typing import Any

import pytest

from picosim import topics
from picosim.clock import UNSYNCED_RTC_EPOCH, PicoClock
from picosim.manifest import Manifest

type Offline = Callable[..., Manifest]


def _by_kind(manifest: Manifest, kind: str) -> list[dict[str, Any]]:
    return manifest.messages(kind)


def _acks(manifest: Manifest) -> list[tuple[str, str]]:
    return [(a["cmd_id"], a["res"]) for a in _by_kind(manifest, "ack")]


def _commands(manifest: Manifest) -> list[dict[str, Any]]:
    return manifest.messages("cmd", sender="laptop")


def test_happy_path(offline: Offline) -> None:
    manifest = offline("happy_path")
    (cmd,) = _commands(manifest)
    (start, end) = _by_kind(manifest, "run")
    assert _acks(manifest) == [(cmd["id"], "ok")]
    assert (start["ev"], start["dur"], start["cmd_id"]) == ("start", 30, cmd["id"])
    assert (end["ev"], end["reason"], end["n_data"]) == ("end", "duration", 30)


def test_cmd_all_one_ack_per_pico_and_shared_session(offline: Offline) -> None:
    manifest = offline("session_three_picos")
    (session,) = manifest.messages("session")
    (cmd,) = _commands(manifest)
    acks = _by_kind(manifest, "ack")
    starts = [r for r in _by_kind(manifest, "run") if r["ev"] == "start"]
    assert sorted(a["dev"] for a in acks) == sorted(manifest.devices)
    assert {a["cmd_id"] for a in acks} == {cmd["id"]}
    assert {(r["session"], r["cmd_id"]) for r in starts} == {(session["id"], cmd["id"])}
    tags = manifest.messages("tag")
    assert {(t["dev"], t["run"]) for t in tags} == {(r["dev"], r["run"]) for r in starts}


def test_manual_stop_uses_default_duration_and_stop_command(offline: Offline) -> None:
    manifest = offline("manual_stop")
    start_cmd, stop_cmd = _commands(manifest)
    start, end = _by_kind(manifest, "run")
    assert start_cmd["dur"] is None
    assert start["dur"] == 600  # PicoConfig.default_dur_s
    assert (end["reason"], end["cmd_id"]) == ("manual", stop_cmd["id"])
    assert _acks(manifest) == [(start_cmd["id"], "ok"), (stop_cmd["id"], "ok")]


def test_command_rejections(offline: Offline) -> None:
    manifest = offline("command_rejections")
    unknown, first, second, stop = _commands(manifest)
    acks = _by_kind(manifest, "ack")
    assert [(a["cmd_id"], a["res"]) for a in acks] == [
        (unknown["id"], "rejected"),
        (first["id"], "ok"),
        (second["id"], "rejected"),
        (stop["id"], "rejected"),
    ]
    assert acks[0]["run"] is None
    assert all(a["run"] == 0 for a in acks[1:])
    assert all(a["msg"] for a in acks if a["res"] == "rejected")


def test_reboot_ends_run_without_end_record(offline: Offline) -> None:
    manifest = offline("reboot_mid_run")
    (device,) = manifest.devices.values()
    lost, after = device.runs
    assert [b.boot for b in device.boots] == [0, 1]
    assert [b.reset_cause for b in device.boots] == ["PWRON", "WDT"]
    assert (lost.boot, lost.end_reason) == (0, None)
    assert (after.boot, after.end_reason, after.run) == (1, "duration", lost.run + 1)
    ends = [r for r in _by_kind(manifest, "run") if r["ev"] == "end"]
    assert [e["run"] for e in ends] == [after.run]
    # Ein Last Will pro Ausschalten, info pro Boot.
    wills = [s for s in manifest.sent if s.will]
    assert len(wills) == 2
    assert [i["boot"] for i in _by_kind(manifest, "info")] == [0, 1]


def test_device_start_without_command(offline: Offline) -> None:
    manifest = offline("device_start")
    start, end = _by_kind(manifest, "run")
    assert (start["cmd_id"], start["dur"], start["session"]) == (None, None, None)
    assert (end["reason"], end["cmd_id"]) == ("manual", None)
    assert _by_kind(manifest, "ack") == []


def test_alerts_and_sensor_errors(offline: Offline) -> None:
    manifest = offline("alerts_and_errors")
    alerts = _by_kind(manifest, "alert")
    assert [(a["id"], a["state"]) for a in alerts] == [
        ("temp_high", "raised"),
        ("temp_high", "cleared"),
        ("temp_high", "raised"),
        ("temp_high", "cleared"),
    ]
    assert alerts[0]["val"] > alerts[0]["thr"]
    # Die ersten beiden in der Messreihe, die letzten beiden danach (Spec 0.5.0).
    assert [a["run"] is None for a in alerts] == [False, False, True, True]
    assert all((a["run"] is None) == (a["ref_seq"] is None) for a in alerts)
    alert_topics = {s.topic for s in manifest.sent if "/alert/" in s.topic}
    assert alert_topics == {topics.topic("alert", alerts[0]["dev"], "temp_high")}
    assert [e["module"] for e in _by_kind(manifest, "err")] == ["ds18b20", "dht22"]
    data = _by_kind(manifest, "data")
    assert any(d["m"]["ds18b20"] is None for d in data)
    assert any(d["m"]["dht22"] is None for d in data)
    assert sum(85.0 in (d["m"]["ds18b20"] or {}).values() for d in data) == 1


def test_gain_regulation(offline: Offline) -> None:
    manifest = offline("gain_regulation")
    (start,) = [r for r in _by_kind(manifest, "run") if r["ev"] == "start"]
    gain = start["cfg"]["capture"]["gain_control"]
    assert gain == {"mode": "dark", "stages": [8, 9, 10, 11]}
    captures = [c for d in _by_kind(manifest, "data") for c in d["m"]["tcs3448"]]
    assert {c["gain"] for c in captures} <= set(gain["stages"])
    # Beleuchtet unter 80 % Vollausschlag heruntergeregelt, dunkel die höchste Stufe.
    assert {c["gain"] for c in captures if c["ill"] == "dark"} == {11}
    assert {c["gain"] for c in captures if c["ill"] != "dark"} == {9}
    assert not any(c["sat"] for c in captures)


def test_gated_capture(offline: Offline) -> None:
    manifest = offline("gated_capture")
    (start,) = [r for r in _by_kind(manifest, "run") if r["ev"] == "start"]
    steps = start["cfg"]["capture"]["captures"]
    assert [(s["ill"], s["delay_ms"] > 0) for s in steps] == [
        ("dark", False),
        ("blue", False),
        ("blue", True),
        ("vis", True),
    ]
    for d in _by_kind(manifest, "data"):
        captures = d["m"]["tcs3448"]
        assert [c["gated"] for c in captures] == [s["delay_ms"] > 0 for s in steps]
        # dt wächst mit gap/settle/delay der Schritte und der Integration davor.
        dts = [c["dt"] for c in captures]
        assert dts == sorted(dts)
        assert dts[0] == steps[0]["gap_ms"]
        lit, glow = captures[1], captures[2]
        assert glow["led"] == lit["led"]  # Duty des Pulses, auch wenn gated
        # Nachleuchten: nur ein Bruchteil des direkten Lichts, vor allem in F7.
        assert glow["raw"]["f3"] < lit["raw"]["f3"] / 10
        assert glow["raw"]["f7"] > glow["raw"]["f3"]


def test_scatter_split(offline: Offline) -> None:
    manifest = offline("scatter_split")
    (start,) = [r for r in _by_kind(manifest, "run") if r["ev"] == "start"]
    ills = [s["ill"] for s in start["cfg"]["capture"]["captures"]]
    assert ills == ["dark", "nir", "dark", "blue", "vis"]
    data = _by_kind(manifest, "data")
    assert data
    for d in data:
        captures = d["m"]["tcs3448"]
        assert [c["ill"] for c in captures] == ills
        for c in captures:
            if c["ill"] == "dark":
                assert not c["gated"]
                assert not any(c["led"].values())


def test_ts_null_until_first_sync(offline: Offline) -> None:
    manifest = offline("unsynced_start")
    (device,) = manifest.devices.values()
    clock = device.boots[0].clock
    first_sync_up = clock.syncs[0].up
    data = _by_kind(manifest, "data")
    assert any(d["ts"] is None for d in data)
    assert any(d["ts"] is not None for d in data)
    for d in data:
        assert (d["ts"] is None) == (d["up"] < first_sync_up)


@pytest.mark.parametrize("name", ["unsynced_start", "alerts_and_errors"])
def test_ts_matches_true_time(offline: Offline, name: str) -> None:
    """``ts`` ist die abgerundete Pico-Zeit; sie weicht von der wahren Zeit nur um den
    Fehler der Synchronisation und die Drift seitdem ab (hier wenige ms)."""
    manifest = offline(name)
    (device,) = manifest.devices.values()
    clock = device.boots[0].clock
    for m in manifest.messages(sender=device.dev):
        if m["ts"] is None:
            continue
        true_t = clock.true_time(m["up"])
        assert true_t - 1.05 < m["ts"] <= true_t + 0.05


def test_first_sync_correction_from_rtc_default() -> None:
    clock = PicoClock(boot_at=1_790_812_800.0, drift_ppm=10.0)
    first = clock.sync(1_790_812_802.0, random.Random(0))
    second = clock.sync(1_790_813_702.0, random.Random(1))
    assert first.corr == pytest.approx(first.offset - UNSYNCED_RTC_EPOCH, abs=1e-3)
    # 900 s mit +10 ppm: die Pico-Uhr läuft 9 ms vor, die Korrektur ist etwa -9 ms.
    assert second.corr == pytest.approx(-0.009, abs=0.03)
    assert second.up > first.up


def test_manifest_is_json_serializable(offline: Offline) -> None:
    data = offline("reboot_mid_run").to_json()
    assert json.loads(json.dumps(data)) == data
