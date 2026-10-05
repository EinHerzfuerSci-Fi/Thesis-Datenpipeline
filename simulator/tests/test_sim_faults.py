"""Störungen (``picosim.faults``, plan-simulator.md §6): Was gesendet wird, passt zu seinem
erwarteten Ergebnis, und die Szenarien enthalten die geplanten Fälle."""

import json
import random
from collections import Counter
from collections.abc import Callable
from typing import Any

import pytest

from picosim import topics
from picosim.bus import Sent
from picosim.faults import OK, FaultPlan, Outgoing
from picosim.manifest import Manifest, keys
from picosim.scenarios import SCENARIOS
from picosim.world import run_scenario

type Offline = Callable[..., Manifest]
type SchemaCheck = Callable[[str, bytes], list[str]]

FAULT_SCENARIOS = ["mqtt_outage", "duplicates_and_conflicts", "garbage", "mapping_rules"]


def _json(s: Sent) -> dict[str, Any] | None:
    try:
        value = json.loads(s.payload)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def _key(message: dict[str, Any]) -> tuple[Any, ...]:
    (key,) = keys([message])
    return key


def _by_sender(sent: list[Sent], dev: str) -> list[Sent]:
    return [s for s in sent if s.sender == dev]


@pytest.mark.parametrize("name", FAULT_SCENARIOS)
def test_sent_matches_expectation(
    offline: Offline, name: str, check_schema: SchemaCheck
) -> None:
    """Jede gesendete Nachricht hat genau die Eigenschaft, die ihr Ergebnis begründet."""
    manifest = offline(name)
    earlier: list[Sent] = []
    for s in manifest.sent:
        e, message, kind = s.expect, _json(s), topics.kind_of(s.topic)
        match (e.result, e.stage, e.code):
            case ("ok", None, None):
                assert check_schema(s.topic, s.payload) == [], s
            case ("duplicate", None, None):
                assert any((p.topic, p.payload) == (s.topic, s.payload) for p in earlier)
            case ("conflict", None, None):
                assert message is not None
                assert check_schema(s.topic, s.payload) == []
                # Gleicher Schlüssel; bei info und run genügt derselbe Boot (zweite
                # Nachricht derselben Quelle mit anderer seq, plan-processor.md O5).
                scope = _key(message)
                if message["k"] in {"info", "run"}:
                    scope = scope[:3]
                same_key = [
                    p
                    for p in earlier
                    if (m := _json(p)) is not None
                    and "k" in m
                    and _key(m)[: len(scope)] == scope
                ]
                assert same_key, s
                assert all(p.payload != s.payload for p in same_key)
            case ("ignored", None, None):
                assert kind is None
            case ("error", "json", "json_invalid"):
                assert message is None
            case ("error", "schema", "status_value"):
                assert kind == "status"
                assert s.payload not in (topics.STATUS_ONLINE, topics.STATUS_OFFLINE)
            case ("error", "schema", None):
                assert message is not None
                assert check_schema(s.topic, s.payload) != []
            case ("error", "mapping", "topic_dev"):
                assert message is not None
                assert message["dev"] != s.topic.split("/")[1]
            case ("error", "mapping", "topic_kind"):
                assert message is not None
                assert message["k"] != kind
            case ("error", "mapping", "topic_alarm_id"):
                assert message is not None
                assert message["id"] != s.topic.split("/")[3]
            case ("error", "mapping", "run_boot_mismatch"):
                assert message is not None
                assert message["k"] in {"tele", "log", "err"}
                assert message["run"] is not None
            case ("error", "mapping", "ds18b20_rom_mismatch"):
                assert message is not None
                assert message["k"] == "data"
            case ("error", "db", "runs_end_after_start"):
                assert message is not None
                assert (message["k"], message["ev"], message["up"]) == ("run", "end", 0.0)
            case ("error", "db", "command_acks_cmd_id_device_id_source_key"):
                assert message is not None
                acks = [_json(p) for p in earlier if topics.kind_of(p.topic) == "ack"]
                assert any(a and a["cmd_id"] == message["cmd_id"] for a in acks)
            case _:
                pytest.fail(f"unerwartete Erwartung {e} für {s.topic}")
        earlier.append(s)


@pytest.mark.parametrize("name", FAULT_SCENARIOS)
def test_generated_is_sent_or_lost(offline: Offline, name: str) -> None:
    """Jede erzeugte Nachricht wurde gesendet (ggf. verändert) oder steht in ``lost``."""
    manifest = offline(name)
    lost = Counter((s.sender, s.payload) for s in manifest.lost)
    sent = Counter((s.sender, s.payload) for s in manifest.sent)
    changed = [f for f in manifest.faults if f.fault not in {"drop", "duplicate"}]
    missing = [
        s
        for s in manifest.generated
        if not sent[s.sender, s.payload] and not lost[s.sender, s.payload]
    ]
    # Fehlt eine Nachricht unverändert, hat eine verändernde Störung sie ersetzt.
    assert len(missing) <= len(changed)
    assert all(not sent[key] for key in lost)


def test_outage_buffers_and_resends(offline: Offline) -> None:
    manifest = offline("mqtt_outage")
    steady, backwards, _ = manifest.devices
    status = [
        (s.payload, s.will)
        for s in manifest.sent
        if s.sender == steady and topics.kind_of(s.topic) == "status"
    ]
    assert status == [
        (b"online", False),
        (b"offline", True),
        (b"online", False),
        (b"offline", True),
    ]
    teles = manifest.messages("tele", steady, sent=True)
    assert any(t["buf"]["fill"] > 0 for t in teles)
    assert teles[-1]["mqtt"]["reconnects"] == 1
    # Rückwärts nachgesendet: Ende vor den Daten vor dem Start.
    order = [
        (m["k"], m.get("ev"))
        for m in manifest.messages(sender=backwards, sent=True)
        if m["k"] in {"run", "data"}
    ]
    assert order[0] == ("run", "end")
    assert order[-1] == ("run", "start")


def test_losses(offline: Offline) -> None:
    manifest = offline("mqtt_outage")
    steady, _, lossy = manifest.devices
    sent = {
        m["seq"] for m in manifest.messages("data", steady, sent=True) if m["run"] == 0
    }
    lost = {
        json.loads(s.payload)["seq"]
        for s in manifest.lost
        if s.sender == steady and topics.kind_of(s.topic) == "data"
    }
    assert {3, 10, 11, 12, 13} <= lost
    assert lost.isdisjoint(sent)
    assert sent | lost == set(range(manifest.devices[steady].run(0).n_data))
    runs = [
        (m["run"], m["ev"])
        for s in manifest.lost
        if s.sender == lossy and (m := json.loads(s.payload))["k"] == "run"
    ]
    first, second = (r.run for r in manifest.devices[lossy].runs[:2])
    assert runs == [(first, "start"), (second, "end")]


def test_duplicates_and_conflicts(offline: Offline) -> None:
    manifest = offline("duplicates_and_conflicts")
    by_result = Counter(s.expect.result for s in manifest.sent)
    assert by_result["duplicate"] == 5
    assert by_result["conflict"] == 3
    (first_tag, second_tag) = manifest.messages("tag", sent=True)
    assert first_tag["id"] == second_tag["id"]
    assert (first_tag["value"], second_tag["value"]) == ("a", "b")


def test_mapping_rules(offline: Offline) -> None:
    manifest = offline("mapping_rules")
    (dev,) = manifest.devices
    infos = manifest.messages("info", dev, sent=True)
    assert [(i["boot"], i["seq"]) for i in infos] == [(0, 0), (0, 1), (1, 0)]
    rom = infos[0]["ds18b20"]["rom"]
    wrong = [s for s in manifest.sent if s.expect.code == "ds18b20_rom_mismatch"]
    assert len(wrong) == 2
    assert all(rom not in json.loads(s.payload)["m"]["ds18b20"] for s in wrong)
    stale = [
        json.loads(s.payload)
        for s in manifest.sent
        if s.expect.code == "run_boot_mismatch"
    ]
    last_run = manifest.devices[dev].runs[-1]
    assert [(m["boot"], m["run"]) for m in stale] == [(1, last_run.run)] * 3
    assert last_run.boot == 0
    (start,) = [
        m for m in manifest.messages("cmd", sent=True) if m["session"] is not None
    ]
    assert manifest.messages("session", sent=True) == []
    assert start["session"]
    (note,) = manifest.messages("annotation", sent=True)
    assert note["dev"] not in manifest.devices


def test_rule_first_match_and_times() -> None:
    plan = FaultPlan(rng=random.Random(0))
    plan.drop("data", seq=range(10), times=2)
    out = Outgoing("t", b"x", retain=False)
    results = [len(plan.apply({"k": "data", "seq": n}, out)[0]) for n in range(4)]
    assert results == [0, 0, 1, 1]
    assert plan.apply({"k": "tele", "seq": 0}, out)[0] == [out]
    assert out.expect is OK


def test_faults_deterministic(offline: Offline) -> None:
    first = offline("mqtt_outage")
    again = run_scenario(SCENARIOS["mqtt_outage"], seed=0, start=first.start)
    assert [(s.topic, s.payload, s.expect) for s in again.sent] == [
        (s.topic, s.payload, s.expect) for s in first.sent
    ]


def test_manifest_lists_faults(offline: Offline) -> None:
    data = offline("mapping_rules").to_json()
    assert json.loads(json.dumps(data)) == data
    assert {f["fault"] for f in data["faults"]} >= {
        "wrong_rom",
        "wrong_alarm_topic",
        "end_before_start",
        "double_ack",
        "repeat_info",
        "stale_run",
    }
    assert data["expected"]["error/db"] == 2
