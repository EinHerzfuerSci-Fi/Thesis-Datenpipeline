"""``parse``: Stufen json/schema und Prüfungen Topic ↔ Payload (plan-processor.md 5.1).

Orakel sind die Szenarien von picosim: Für jede gesendete Nachricht steht im Manifest das
erwartete Ergebnis. Was an ``parse`` scheitern muss (json, schema, Topic, status,
ignored), muss hier mit genau diesem Ergebnis enden; alles andere muss gültig sein.
"""

import json

import pytest
from processing_helpers import DEV, row, rows, scenario

from pipeline.common.raw_store import FALLBACK_PREFIX
from pipeline.processing import parse as parse_module
from pipeline.processing.keys import BootKey, DataKey, UuidKey
from pipeline.processing.parse import Parsed, parse
from pipeline.processing.rows import Outcome

# Ergebnisse, die schon parse festlegt; alle übrigen entscheidet erst die Abbildung.
PARSE_CODES = {
    "json_invalid",
    "status_value",
    "topic_dev",
    "topic_kind",
    "topic_alarm_id",
}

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


@pytest.mark.parametrize("name", SCENARIOS)
def test_parse_wie_im_manifest(name):
    for sent, raw in rows(scenario(name)):
        result = parse(raw)
        e = sent.expect
        if e.result == "ignored":
            assert result == Outcome("ignored"), sent
        elif e.stage in {"json", "schema"} or e.code in PARSE_CODES:
            assert isinstance(result, Outcome), sent
            assert (result.result, result.error_stage) == (e.result, e.stage), sent
            if e.code is not None:
                assert result.error_code == e.code, sent
        else:
            assert isinstance(result, Parsed), (sent, result)


def test_schluessel_und_stand_zeile():
    kinds = set()
    for _sent, raw in rows(scenario("session_three_picos")):
        parsed = parse(raw)
        assert isinstance(parsed, Parsed)
        kinds.add(parsed.kind)
        outcome = parsed.outcome()
        assert outcome.result == "ok"
        assert outcome.kind == parsed.kind
        if parsed.kind == "status":
            assert parsed.key is None
            assert outcome.device_id == raw.device_id
            continue
        message = json.loads(raw.payload)
        key = parsed.key
        if parsed.kind == "data":
            assert key == DataKey(message["dev"], message["run"], message["seq"], "mqtt")
        elif "seq" in message:
            assert key == BootKey(
                message["dev"], message["boot"], message["k"], message["seq"], "mqtt"
            )
            assert (outcome.boot_id, outcome.seq) == (message["boot"], message["seq"])
        else:
            assert key == UuidKey(message["k"], message["id"])
            assert outcome.record_uuid == message["id"]
    assert kinds >= {"data", "tele", "info", "run", "log", "ack", "status", "cmd", "tag"}


def test_cmd_ziel_aus_dem_topic():
    message = {
        "v": 2,
        "k": "cmd",
        "id": "0b5f4a3c-2f2e-4c55-9d43-6f1d2b1b9a10",
        "act": "stop",
        "dur": None,
        "session": None,
        "profile": None,
        "run": 3,
        "ts": 1.0,
    }
    payload = json.dumps(message)
    single = parse(row(payload, topic=f"thesis/{DEV}/cmd"))
    everyone = parse(row(payload, topic="thesis/all/cmd"))
    invalid = parse(row(payload, topic="thesis/nicht-hex/cmd"))
    assert isinstance(single, Parsed) and single.target_device_id == DEV
    assert single.outcome().device_id == DEV
    assert isinstance(everyone, Parsed) and everyone.target_device_id is None
    assert isinstance(invalid, Outcome)
    assert (invalid.error_stage, invalid.error_code) == ("mapping", "topic_target")


def test_ersatzzeile_des_ingestors():
    note = f"{FALLBACK_PREFIX} DataError: kaputt (SQLSTATE 22021); payload ist Base64"
    result = parse(row("AAEC", decode_note=note))
    assert isinstance(result, Outcome)
    assert (result.result, result.error_stage, result.error_code) == (
        "error",
        "mapping",
        "ingest_fallback",
    )
    assert result.error == note


def test_decode_note_ohne_ersatzzeile_wird_normal_gelesen():
    _sent, raw = next(rows(scenario("happy_path")))
    note_row = row(raw.payload, topic=raw.topic, decode_note="2 NUL-Bytes entfernt")
    assert isinstance(parse(note_row), Parsed)


def test_status_von_ungueltigem_geraet():
    result = parse(row("online", topic="thesis/XYZ/status"))
    assert isinstance(result, Outcome)
    assert (result.error_stage, result.error_code) == ("mapping", "topic_dev")


@pytest.mark.parametrize(
    ("payload", "stage", "code"),
    [
        ('{"v":2,"k":"data"', "json", "json_invalid"),
        ("[1,2]", "schema", "dict_type"),
        ('"x"', "schema", "dict_type"),
        ("{}", "schema", "union_tag_not_found"),
        ('{"k":"zzz"}', "schema", "union_tag_invalid"),
        ('{"v":1,"k":"tele","dev":"e6614103e7a1b2c3","boot":4,"seq":7}', "schema", None),
        # Spec 0.6.0: data und run-Start verlangen v3 (Timing je Aufnahme, gated).
        ('{"v":2,"k":"data","dev":"e6614103e7a1b2c3","boot":4,"seq":7}', "schema", None),
    ],
    ids=[
        "abgeschnitten",
        "liste",
        "string",
        "leer",
        "unbekanntes_k",
        "version_1",
        "data_version_2",
    ],
)
def test_json_und_schema(payload, stage, code):
    result = parse(row(payload, topic=None))
    assert isinstance(result, Outcome)
    assert (result.result, result.error_stage) == ("error", stage)
    if code is not None:
        assert result.error_code == code
    assert result.error


def test_schluessel_auch_bei_fehlern_soweit_lesbar():
    payload = '{"v":1,"k":"tele","dev":"e6614103e7a1b2c3","boot":4,"run":null,"seq":7}'
    result = parse(row(payload, topic=None))
    assert isinstance(result, Outcome)
    assert (result.kind, result.schema_version, result.device_id) == ("tele", 1, DEV)
    assert (result.boot_id, result.run_id, result.seq) == (4, None, 7)


def test_ungueltige_schluessel_werden_nicht_uebernommen():
    payload = '{"v":true,"k":"tele","dev":"XYZ","boot":-1,"seq":99999999999}'
    result = parse(row(payload, topic=None))
    assert isinstance(result, Outcome)
    assert result.kind == "tele"
    assert (result.schema_version, result.device_id, result.boot_id, result.seq) == (
        None,
        None,
        None,
        None,
    )


def test_laptop_nachricht_auf_sd():
    payload = json.dumps(
        {
            "v": 2,
            "k": "tag",
            "id": "0b5f4a3c-2f2e-4c55-9d43-6f1d2b1b9a10",
            "dev": DEV,
            "run": 1,
            "key": "a",
            "value": "b",
            "ts": 1.0,
        }
    )
    result = parse(row(payload, topic=None))
    assert isinstance(result, Outcome)
    assert (result.error_stage, result.error_code) == ("mapping", "laptop_kind_on_sd")
    assert result.record_uuid == "0b5f4a3c-2f2e-4c55-9d43-6f1d2b1b9a10"


def test_sd_zeile_eines_pico_datensatzes():
    sent, _raw = next(
        (s, r) for s, r in rows(scenario("happy_path")) if s.topic.endswith("/data")
    )
    result = parse(row(sent.payload.decode(), topic=None))
    assert isinstance(result, Parsed)
    assert result.key == DataKey(json.loads(sent.payload)["dev"], 0, 0, "sd")


def test_lange_meldung_wird_gekuerzt():
    result = parse(row('{"v":2,"k":"data"' + " " * 2000, topic=None))
    assert isinstance(result, Outcome)
    assert result.error is not None and len(result.error) <= 500


def test_unerwartete_ausnahme_wird_error_mit_klassenname(monkeypatch, caplog):
    class Broken:
        def validate_json(self, _payload):
            raise KeyError("x")

    monkeypatch.setattr(parse_module, "record_adapter", Broken())
    result = parse(row('{"v":2,"k":"tele","dev":"e6614103e7a1b2c3"}'))
    assert isinstance(result, Outcome)
    assert (result.result, result.error_stage, result.error_code) == (
        "error",
        "schema",
        "builtins.KeyError",
    )
    assert result.device_id == DEV
    (record,) = [r for r in caplog.records if r.levelname == "ERROR"]
    assert record.exc_info is not None
