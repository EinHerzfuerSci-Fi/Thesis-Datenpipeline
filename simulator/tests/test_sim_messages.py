"""Jede erzeugte Nachricht entspricht der Spec und den Regeln aus architecture.md §3.

Geprüft wird, was die Picos erzeugen (``Manifest.generated``), vor den Störungen aus
``picosim.faults``; Datensätze, die ein simulierter Firmware-Fehler absichtlich falsch
macht (``expect`` ≠ ``ok``), sind bei den Konsistenzregeln ausgenommen. Die Störungen selbst
prüft ``test_sim_faults.py``.
"""

import json
from collections import defaultdict
from collections.abc import Callable
from typing import Any

from picosim.manifest import Manifest
from picosim.scenarios import SCENARIOS
from picosim.world import run_scenario

type Offline = Callable[..., Manifest]


def test_messages_match_schema(
    offline: Offline, scenario_name: str, check_schema: Callable[[str, bytes], list[str]]
) -> None:
    manifest = offline(scenario_name)
    errors = {
        f"{s.topic} #{i}": err
        for i, s in enumerate(manifest.generated)
        if (err := check_schema(s.topic, s.payload))
    }
    assert errors == {}


def test_seq_counts_per_kind_and_scope(offline: Offline, scenario_name: str) -> None:
    """``data`` zählt pro Messreihe ab 0, alle anderen Typen pro Boot ab 0, ohne Lücken."""
    seqs: dict[tuple[Any, ...], list[int]] = defaultdict(list)
    for m in offline(scenario_name).messages():
        if "seq" not in m:
            continue
        scope = (
            (m["dev"], m["run"]) if m["k"] == "data" else (m["dev"], m["boot"], m["k"])
        )
        seqs[scope].append(m["seq"])
    assert seqs
    for scope, values in seqs.items():
        assert values == list(range(len(values))), scope


def test_up_monotonic_per_boot(offline: Offline, scenario_name: str) -> None:
    last: dict[tuple[str, int], float] = {}
    for m in offline(scenario_name).messages():
        if "up" not in m:
            continue
        key = (m["dev"], m["boot"])
        assert m["up"] >= last.get(key, 0.0), m
        last[key] = m["up"]


def test_run_start_and_end_consistent(offline: Offline, scenario_name: str) -> None:
    manifest = offline(scenario_name)
    runs = defaultdict(dict)
    n_data: dict[tuple[str, int], int] = defaultdict(int)
    for m in manifest.messages():
        if m["k"] == "run":
            runs[m["dev"], m["run"]][m["ev"]] = m
        elif m["k"] == "data":
            n_data[m["dev"], m["run"]] += 1
    for key, events in runs.items():
        start, end = events["start"], events.get("end")
        truth = manifest.devices[key[0]].run(key[1])
        assert n_data[key] == truth.n_data
        if end is None:
            assert truth.end_reason is None
            continue
        assert end["boot"] == start["boot"]
        assert end["up"] >= start["up"]
        assert end["seq"] > start["seq"]
        assert end["n_data"] == n_data[key]
        assert end["reason"] == truth.end_reason


def test_cross_record_rules(offline: Offline, scenario_name: str) -> None:
    """Konsistenzregeln, die das JSON-Schema nicht ausdrücken kann (spec-aenderungen.md #4)."""
    manifest = offline(scenario_name)
    messages = [
        json.loads(s.payload) for s in manifest.generated if s.expect.result == "ok"
    ]
    roms = {
        (m["dev"], m["boot"]): m["ds18b20"]["rom"] for m in messages if m["k"] == "info"
    }
    data_seqs = {(m["dev"], m["run"], m["seq"]) for m in messages if m["k"] == "data"}
    for m in messages:
        match m["k"]:
            case "info":
                for led in m["leds"]:
                    assert (led["peak_nm"] is None) == (led["id"] == "vis")
                if m["sd"] is not None:
                    assert m["sd"]["free"] <= m["sd"]["total"]
            case "tele":
                assert m["buf"]["fill"] <= m["buf"]["cap"]
                if m["ntp"] is not None:
                    assert m["ntp"]["last_up"] <= m["up"]
            case "data" if m["m"]["ds18b20"] is not None:
                assert list(m["m"]["ds18b20"]) == [roms[m["dev"], m["boot"]]]
            case "alert" if m["run"] is None:
                assert m["ref_seq"] is None
            case "alert":
                assert (m["dev"], m["run"], m["ref_seq"]) in data_seqs
            case _:
                pass


def test_retained_only_where_specified(offline: Offline, scenario_name: str) -> None:
    for s in offline(scenario_name).sent:
        kind = s.topic.split("/")[2]
        assert s.retain == (kind in {"info", "alert", "status"}), s.topic


def test_deterministic(offline: Offline) -> None:
    """Gleicher Seed und Start ergeben byte-gleiche Nachrichten; anderer Seed andere Geräte."""
    first = offline("session_three_picos")
    again = run_scenario(SCENARIOS["session_three_picos"], seed=0, start=first.start)
    other = offline("session_three_picos", seed=1)
    assert [(s.t, s.topic, s.payload) for s in again.sent] == [
        (s.t, s.topic, s.payload) for s in first.sent
    ]
    assert set(other.devices).isdisjoint(first.devices)
