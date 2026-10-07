"""Duplikaterkennung (plan-processor.md 5.5, P7) mit einer Suche im Speicher."""

import json
from dataclasses import replace
from datetime import timedelta

from processing_helpers import MemoryCopies, rows, run_batches, scenario, sd_row

from pipeline.processing.core import WINDOW, process_batch
from pipeline.processing.keys import BootRef, DataKey
from pipeline.processing.state import BootState, Cache


def _happy():
    return [raw for _, raw in rows(scenario("happy_path"))]


def _data(raws):
    return [r for r in raws if (r.topic or "").endswith("/data")]


def test_kopie_im_batch():
    raws = _happy()
    first = _data(raws)[3]
    changed = json.loads(first.payload)
    changed["m"]["dht22"]["t"] += 1.0
    duplicate = replace(first, id=900)
    conflict = replace(first, id=901, payload=json.dumps(changed))
    outcomes, _, _ = run_batches([*raws, duplicate, conflict], 1000)
    by_id = {raw.id: o for raw, o in outcomes}
    assert (by_id[900].result, by_id[900].duplicate_of) == ("duplicate", first.id)
    assert (by_id[901].result, by_id[901].duplicate_of) == ("conflict", first.id)


def test_kopie_aus_frueherem_batch():
    raws = _happy()
    first = _data(raws)[3]
    outcomes, cache, copies = run_batches(raws, 1000)
    later = process_batch([replace(first, id=900)], cache, copies)
    ((_, o),) = later.outcomes
    assert (o.result, o.duplicate_of) == ("duplicate", first.id)
    # Gesucht wurde mit der Untergrenze aus der Messreihe.
    (wanted,) = copies.calls[-1]
    run = cache.runs[DataKey(first.device_id or "", 0, 3, "mqtt").scope]
    assert wanted.since == run.created_at - WINDOW
    assert outcomes


def test_unbekannter_bereich_wird_nicht_gesucht():
    copies = MemoryCopies()
    process_batch(_data(_happy())[:5], Cache(), copies)
    assert copies.calls == [[]]


def test_erste_kopie_mit_fehler_zaehlt_nicht():
    """Zweimal derselbe Datensatz mit falscher ROM: beide error, kein duplicate."""
    manifest = scenario("mapping_rules")
    wrong = [
        raw for sent, raw in rows(manifest) if sent.expect.code == "ds18b20_rom_mismatch"
    ]
    raws = [raw for _, raw in rows(manifest)]
    outcomes, _, _ = run_batches([*raws, replace(wrong[0], id=9_000)], 1000)
    by_id = {raw.id: o for raw, o in outcomes}
    assert by_id[9_000].error_code == "ds18b20_rom_mismatch"


def test_superseded_ist_erste_kopie_seiner_quelle():
    manifest = scenario("happy_path")
    raws = [raw for _, raw in rows(manifest)]
    info = next(s for s in manifest.generated if s.topic.endswith("/info"))
    first_sd = sd_row(info.payload, 5_000)
    second_sd = sd_row(info.payload, 5_001)
    outcomes, _, _ = run_batches([*raws, first_sd, second_sd], 1)
    by_id = {raw.id: o for raw, o in outcomes}
    assert by_id[5_000].result == "superseded"
    assert (by_id[5_001].result, by_id[5_001].duplicate_of) == ("duplicate", 5_000)


def test_zweite_info_nach_neustart_des_processor():
    """Der Boot kommt aus der DB (ohne raw_id der füllenden info): duplicate_of wird
    über FirstCopies.find_filler gesucht (O5)."""
    manifest = scenario("mapping_rules")
    raws = [raw for _, raw in rows(manifest)]
    infos = [r for r in raws if (r.topic or "").endswith("/info")]
    first, second = infos[0], infos[1]
    before = [r for r in raws if r.id < second.id]
    _, cache, copies = run_batches(before, 1000)
    ref = BootRef(json.loads(first.payload)["dev"], 0)
    cache.boots[ref] = _without_raw_id(cache.boots[ref])
    result = process_batch([second], cache, copies)
    ((_, o),) = result.outcomes
    assert (o.result, o.duplicate_of) == ("conflict", first.id)


def test_fuellende_nachricht_nicht_gefunden():
    manifest = scenario("mapping_rules")
    raws = [raw for _, raw in rows(manifest)]
    second = [r for r in raws if (r.topic or "").endswith("/info")][1]
    _, cache, _copies = run_batches([r for r in raws if r.id < second.id], 1000)
    ref = BootRef(json.loads(second.payload)["dev"], 0)
    cache.boots[ref] = _without_raw_id(cache.boots[ref])
    result = process_batch([second], cache, MemoryCopies())
    ((_, o),) = result.outcomes
    assert (o.result, o.error_stage, o.error_code) == (
        "error",
        "mapping",
        "first_copy_missing",
    )


def test_untergrenze_schliesst_alte_kopien_aus():
    """Die Suche nutzt created_at - W; eine erste Kopie davor findet sie nicht (in der DB
    nur bei Commit-Rennen über W, plan-processor.md 4.4)."""
    raws = _happy()
    first = _data(raws)[0]
    _, cache, copies = run_batches(raws, 1000)
    for key, run in list(cache.runs.items()):
        cache.runs[key] = replace(
            run, created_at=run.created_at + WINDOW + timedelta(days=1)
        )
    result = process_batch([replace(first, id=900)], cache, copies)
    ((_, o),) = result.outcomes
    assert o.result == "ok"


def _without_raw_id(boot: BootState) -> BootState:
    return replace(boot, info_raw_id=None)
