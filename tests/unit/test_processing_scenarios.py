"""Kern ohne DB über ganze picosim-Szenarien (plan-processor.md 12.2): Jede gesendete
Nachricht bekommt genau das Ergebnis aus dem Manifest, egal wie die Nachrichten auf
Batches verteilt sind. Ausnahme: Was erst die Datenbank ablehnt (Stufe ``db``), ist hier
noch ``ok`` (Schritt 6)."""

import json

import pytest
from processing_helpers import outcome_key, rows, run_batches, scenario, sd_row

SCENARIOS = [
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
    "mqtt_outage",
    "duplicates_and_conflicts",
    "garbage",
    "mapping_rules",
]


@pytest.mark.parametrize("size", [1, 7, 1000])
@pytest.mark.parametrize("name", SCENARIOS)
def test_ergebnisse_wie_im_manifest(name, size):
    pairs = list(rows(scenario(name)))
    outcomes, _cache, _copies = run_batches([raw for _, raw in pairs], size)
    by_id = {raw.id: (raw, o) for raw, o in outcomes}
    for sent, raw in pairs:
        _, o = by_id[raw.id]
        e = sent.expect
        if e.stage == "db":
            assert o.result == "ok", (sent, o)
            continue
        assert (o.result, o.error_stage) == (e.result, e.stage), (sent, o)
        if e.code is not None:
            assert o.error_code == e.code, (sent, o)
        if o.result in {"duplicate", "conflict"}:
            assert o.duplicate_of is not None and o.duplicate_of < raw.id
            first_raw, first = by_id[o.duplicate_of]
            assert first.result in {"ok", "superseded"}
            assert first_raw.source == raw.source
            if o.result == "duplicate":
                assert first_raw.payload == raw.payload
                assert outcome_key(first_raw, first) == outcome_key(raw, o)


@pytest.mark.parametrize(
    "name", ["happy_path", "duplicates_and_conflicts", "mapping_rules"]
)
def test_kopien_der_sd_karte(name):
    """Dieselben Datensätze als zweite und dritte SD-Kopie (zwei Importe): Die erste
    SD-Kopie ist neben MQTT ok bzw. superseded, die zweite ist duplicate der ersten."""
    manifest = scenario(name)
    mqtt = [raw for _, raw in rows(manifest)]
    pico = [s for s in manifest.generated if s.sender != "laptop"]
    first_import = [sd_row(s.payload, 10_000 + i) for i, s in enumerate(pico)]
    second_import = [sd_row(s.payload, 20_000 + i) for i, s in enumerate(pico)]
    outcomes, _, _ = run_batches(mqtt + first_import + second_import, 50)
    by_id = {raw.id: o for raw, o in outcomes}
    for first, again in zip(first_import, second_import, strict=True):
        o1, o2 = by_id[first.id], by_id[again.id]
        if o1.result in {"ok", "superseded"}:
            assert (o2.result, o2.duplicate_of) == ("duplicate", first.id), (first, o2)
        else:
            assert o2.result == o1.result


def test_sd_kopie_neben_mqtt_ist_kein_duplikat():
    manifest = scenario("happy_path")
    mqtt = [raw for _, raw in rows(manifest)]
    data = [s for s in manifest.generated if s.topic.endswith("/data")]
    sd = [sd_row(s.payload, 5_000 + i) for i, s in enumerate(data)]
    outcomes, _, _ = run_batches(mqtt + sd, 1000)
    sd_results = {o.result for raw, o in outcomes if raw.source == "sd"}
    assert sd_results == {"ok"}
    assert len({json.loads(r.payload)["seq"] for r in sd}) == len(sd)
