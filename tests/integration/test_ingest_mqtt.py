"""Der MQTT-Ingestor als Subprozess gegen TimescaleDB und Mosquitto im Container.

Prüft die Zusagen aus docs/plan-mqtt-ingest.md (9.2): alles gespeichert, PUBACK erst
nach dem Commit, kein Verlust bei DB- oder Broker-Neustart, geordnetes Beenden mit
``disconnected`` vor ``stop``, zweite Instanz beendet sich.
"""

import time
from collections.abc import Iterator

import paho.mqtt.client as mqtt
import pytest
from containers import (
    MQTT_PASSWORDS,
    Broker,
    RawDb,
    start_broker,
    wait_for_port,
)
from services import connected_count, publish, wait_connected, wait_until

pytestmark = pytest.mark.integration

DEV = "e6614103e7a1b2c3"


def payloads(raw_db: RawDb) -> list[str]:
    with raw_db.connect() as conn:
        return [
            r[0] for r in conn.execute("SELECT payload FROM raw_messages ORDER BY id")
        ]


def data(n: int, start: int = 0) -> list[tuple[str, bytes]]:
    return [
        (f"thesis/{DEV}/data", f'{{"n":{i}}}'.encode()) for i in range(start, start + n)
    ]


def test_alles_gespeichert(raw_db, broker, start_ingestor):
    ingestor = start_ingestor(broker)
    wait_connected(raw_db)
    messages = [
        (f"thesis/{DEV}/data", b'{"k":"data"}'),
        (f"thesis/{DEV}/cmd", b'{"k":"cmd"}'),
        ("thesis/all/cmd", b'{"k":"cmd"}'),
        ("thesis/laptop/tag", b'{"k":"tag"}'),
        ("thesis/foo/bar", b"irgendwas"),
        (f"thesis/{DEV}/log", b'{"k":"log"}\x00\x00'),
        (f"thesis/{DEV}/err", b"\xff\xfe"),
    ]
    publish(broker, messages)
    wait_until(lambda: len(payloads(raw_db)) == len(messages), what="alle gespeichert")

    with raw_db.connect() as conn:
        rows = conn.execute(
            "SELECT topic, device_id, source, mqtt_dup, mqtt_retained, payload, decode_note"
            " FROM raw_messages ORDER BY id"
        ).fetchall()
    by_topic = {r[0]: r for r in rows}
    assert by_topic[f"thesis/{DEV}/data"][1:] == (
        DEV,
        "mqtt",
        False,
        False,
        '{"k":"data"}',
        None,
    )
    assert by_topic[f"thesis/{DEV}/cmd"][1] is None
    assert by_topic["thesis/all/cmd"][1] is None
    assert by_topic["thesis/laptop/tag"][1] is None
    assert by_topic["thesis/foo/bar"][1] is None
    assert by_topic[f"thesis/{DEV}/log"][5:] == ('{"k":"log"}', "2 NUL-Bytes entfernt")
    assert by_topic[f"thesis/{DEV}/err"][6] == (
        "2 ungültige UTF-8-Folgen durch U+FFFD ersetzt"
    )
    assert ingestor.metric("pipeline_mqtt_messages_stored_total") == len(messages)
    assert ingestor.metric("pipeline_mqtt_connected") == 1
    # Ohne Anmeldung warnt der Ingestor beim Start (ADR 0007).
    assert any(
        line["level"] == "WARNING" and "MQTT_AUTH=off" in line["msg"]
        for line in ingestor.logs()
    )


def test_retained_wird_markiert(raw_db, broker, start_ingestor):
    publish(broker, [(f"thesis/{DEV}/info", b'{"k":"info"}')], retain=True)
    ingestor = start_ingestor(broker)
    wait_until(lambda: len(payloads(raw_db)) == 1, what="retained zugestellt")
    assert raw_db.scalar("SELECT mqtt_retained FROM raw_messages") is True
    assert ingestor.stop() == 0


def test_geordneter_stopp(raw_db, broker, start_ingestor):
    ingestor = start_ingestor(broker)
    wait_connected(raw_db)
    publish(broker, data(20))
    wait_until(lambda: len(payloads(raw_db)) == 20, what="gespeichert")
    assert ingestor.stop() == 0

    with raw_db.connect() as conn:
        events = [
            r[0] for r in conn.execute("SELECT event FROM ingest_events ORDER BY ts, id")
        ]
        kinds = [r[0] for r in conn.execute("SELECT end_kind FROM ingest_connections")]
    assert events == ["start", "connected", "disconnected", "stop"]
    assert kinds == ["disconnected"]
    messages = [line["msg"] for line in ingestor.logs()]
    assert "Verbindung getrennt" in messages
    assert "Verbindung unerwartet getrennt" not in messages


def test_ack_erst_nach_commit(raw_db, broker, start_ingestor):
    first = start_ingestor(broker)
    wait_connected(raw_db)
    raw_db.pause()
    try:
        publish(broker, data(10))
        time.sleep(2)  # angekommen, aber nicht committet
        first.kill()
    finally:
        raw_db.unpause()
    assert payloads(raw_db) == []

    second = start_ingestor(broker)
    expected = {f'{{"n":{i}}}' for i in range(10)}
    wait_until(lambda: set(payloads(raw_db)) >= expected, what="erneut zugestellt")
    # Die erneute Zustellung trägt das DUP-Flag.
    assert raw_db.scalar("SELECT bool_and(mqtt_dup) FROM raw_messages") is True
    assert second.stop() == 0


def test_db_ausfall_im_betrieb(raw_db, broker, start_ingestor):
    ingestor = start_ingestor(broker)
    wait_connected(raw_db)
    publish(broker, data(5))
    wait_until(lambda: len(payloads(raw_db)) == 5, what="vor dem Ausfall")
    raw_db.pause()
    try:
        publish(broker, data(5, start=5))
        time.sleep(5)
    finally:
        raw_db.unpause()
    expected = {f'{{"n":{i}}}' for i in range(10)}
    wait_until(lambda: set(payloads(raw_db)) == expected, timeout_s=60, what="nachgeholt")
    assert ingestor.proc.poll() is None
    assert ingestor.stop() == 0


def test_zweite_instanz_beendet_die_erste(raw_db, broker, start_ingestor):
    first = start_ingestor(broker)
    wait_connected(raw_db)
    second = start_ingestor(broker)
    assert first.proc.wait(15) == 1
    wait_until(lambda: connected_count(raw_db) >= 2, what="zweite verbunden")
    assert any(
        line["msg"] == "Session von anderer Instanz übernommen" for line in first.logs()
    )
    # Die zweite läuft weiter und speichert.
    publish(broker, data(3))
    wait_until(lambda: len(payloads(raw_db)) == 3, what="zweite speichert")
    assert second.proc.poll() is None
    assert second.stop() == 0


@pytest.fixture
def persistent_broker() -> Iterator[Broker]:
    container, port = start_broker(persistence="sqlite")
    with container:
        wait_for_port("127.0.0.1", port)
        yield Broker("127.0.0.1", port, container)


def test_broker_neustart_bei_unbestaetigtem_batch(
    raw_db, persistent_broker, start_ingestor
):
    ingestor = start_ingestor(persistent_broker)
    wait_connected(raw_db)
    raw_db.pause()
    try:
        publish(persistent_broker, data(10))
        time.sleep(6)  # SQLite-Plugin schreibt alle 5 s
        persistent_broker.restart()
        wait_until(
            lambda: ingestor.metric("pipeline_mqtt_connected") == 1, what="neu verbunden"
        )
    finally:
        raw_db.unpause()
    expected = {f'{{"n":{i}}}' for i in range(10)}
    wait_until(lambda: set(payloads(raw_db)) >= expected, timeout_s=60, what="alles da")
    assert ingestor.proc.poll() is None
    assert ingestor.stop() == 0


def test_rueckstau_und_broker_persistenz(raw_db, persistent_broker, start_ingestor):
    # Session anlegen, dann offline gehen.
    first = start_ingestor(persistent_broker)
    wait_connected(raw_db)
    assert first.stop() == 0

    count = 3000
    publish(persistent_broker, data(count))
    time.sleep(6)  # SQLite-Plugin schreibt alle 5 s
    persistent_broker.restart()

    second = start_ingestor(persistent_broker)
    start = time.monotonic()
    wait_until(lambda: len(payloads(raw_db)) >= count, timeout_s=60, what="Rückstau")
    elapsed = time.monotonic() - start
    batches = second.metric("pipeline_mqtt_batch_messages_count")
    assert len(set(payloads(raw_db))) == count
    # Bei Rückstau entstehen große Batches, nicht einer pro Nachricht.
    assert count / batches > 100, (batches, elapsed)
    assert second.stop() == 0


def test_ingestor_mit_anmeldung(raw_db, auth_broker, start_ingestor):
    ingestor = start_ingestor(
        auth_broker,
        {
            "MQTT_AUTH": "on",
            "MQTT_USERNAME": "ingestor",
            "MQTT_PASSWORD": MQTT_PASSWORDS["ingestor"],
        },
    )
    wait_connected(raw_db)
    pico = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"pico-{DEV}")
    pico.username_pw_set(DEV, MQTT_PASSWORDS[DEV])
    pico.connect(auth_broker.host, auth_broker.port)
    pico.loop_start()
    try:
        pico.publish(f"thesis/{DEV}/data", b'{"k":"data"}', qos=1).wait_for_publish(5)
    finally:
        pico.disconnect()
        pico.loop_stop()
    wait_until(lambda: payloads(raw_db) == ['{"k":"data"}'], what="mit Anmeldung")
    assert not any("MQTT_AUTH=off" in line["msg"] for line in ingestor.logs())
    assert ingestor.stop() == 0


def test_ingestor_ohne_zugangsdaten_beendet_sich(raw_db, broker, start_ingestor):
    ingestor = start_ingestor(broker, {"MQTT_AUTH": "on"})
    assert ingestor.proc.wait(15) == 1
    assert any(line["msg"] == "Ungültige Konfiguration" for line in ingestor.logs())
