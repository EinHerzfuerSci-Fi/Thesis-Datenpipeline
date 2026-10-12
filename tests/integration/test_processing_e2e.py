"""Abnahme Ende zu Ende (plan-processor.md 12.3, Schritt 11): alle picosim-Szenarien,
auch mit Störungen, über Mosquitto → Ingestor → processor (beide als Subprozess), gegen
das Manifest. Danach ein Neustart des Ingestors: Der Broker stellt die Retained-Nachrichten
erneut zu, sie müssen als Kopien erkannt werden.

Der Broker der Tests läuft ohne Anmeldung (``MQTT_AUTH=off``); nur so kommt das
unbekannte Topic aus ``garbage`` an (ADR 0007)."""

import pytest
from containers import Broker, RawDb
from manifest_check import assert_db_matches_manifest, redelivered
from services import wait_connected, wait_until

from picosim.scenarios import SCENARIOS
from picosim.scheduler import Pace
from picosim.world import MqttOptions, run_scenario

pytestmark = pytest.mark.integration

ALL = [name for name in SCENARIOS if not name.startswith("soak")]


def settled(raw_db: RawDb, expected: int) -> bool:
    return (
        raw_db.scalar("SELECT count(*) FROM raw_messages") >= expected
        and raw_db.scalar("SELECT count(*) FROM processing_backlog") == 0
    )


@pytest.mark.parametrize("name", ALL)
def test_szenario_wie_im_manifest(
    raw_db: RawDb, broker: Broker, start_ingestor, start_processor, name: str
):
    ingestor = start_ingestor(broker)
    wait_connected(raw_db)
    processor = start_processor()
    manifest = run_scenario(
        SCENARIOS[name],
        seed=700,
        pace=Pace.FAST,
        speed=25.0,
        mqtt=MqttOptions(broker.host, broker.port, persistent_session=False),
    )
    wait_until(
        lambda: settled(raw_db, len(manifest.sent)), timeout_s=60, what="verarbeitet"
    )
    assert_db_matches_manifest(raw_db, manifest)

    # Neustart des Ingestors: retained info, alert und status kommen noch einmal.
    assert ingestor.stop() == 0
    start_ingestor(broker)
    extra = redelivered(manifest)
    total = len(manifest.sent) + len(extra)
    wait_until(
        lambda: settled(raw_db, total), timeout_s=30, what="Neuzustellung verarbeitet"
    )
    assert_db_matches_manifest(raw_db, manifest, extra)
    assert processor.stop() == 0
