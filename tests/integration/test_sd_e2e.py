"""Abschluss Ende zu Ende (plan-sd-import.md 11.3): picosim → SD-Dateien → ``import_file``
→ ``processor`` (Subprozess) → ``imports`` ``complete``/``incomplete`` nach ADR 0009 D und
jede SD-Zeile mit ihrem erwarteten Ergebnis. Für ``lost_end_then_sd`` zusätzlich erst der
MQTT-Weg (Broker → Ingestor), dann der SD-Import: Die SD-Kopien sind ``duplicate``, das
verlorene Ende und der verlorene Start kommen von der Karte."""

from pathlib import Path

import pytest
from containers import Broker, RawDb
from manifest_check import assert_db_matches_manifest, assert_sd_matches_manifest
from services import wait_connected, wait_until

from picosim.scenarios import SCENARIOS
from picosim.scheduler import Pace
from picosim.world import MqttOptions, run_scenario
from pipeline.sd_import.core import import_file

pytestmark = pytest.mark.integration

SD_SCENARIOS = ["happy_path", "reboot_mid_run", "sd_power_loss", "mapping_rules"]


def settled(raw_db: RawDb, expected: int) -> bool:
    return (
        raw_db.scalar("SELECT count(*) FROM raw_messages") >= expected
        and raw_db.scalar("SELECT count(*) FROM processing_backlog") == 0
        and raw_db.scalar("SELECT count(*) FROM imports WHERE status = 'landed'") == 0
    )


def import_all(raw_db: RawDb, sd_dir: Path, manifest) -> int:
    lines = 0
    with raw_db.connect("ingestor") as conn:
        for sd_file in manifest.sd_files:
            result = import_file(
                conn, sd_dir / sd_file.relative, archive_root=sd_dir / "archive"
            )
            assert result.status == "landed", result
            lines += result.lines
    return lines


@pytest.mark.parametrize("name", SD_SCENARIOS)
def test_sd_dateien_wie_im_manifest(raw_db: RawDb, tmp_path: Path, start_processor, name):
    sd_dir = tmp_path / "sd"
    manifest = run_scenario(SCENARIOS[name], seed=11, sd_dir=sd_dir)
    processor = start_processor()
    lines = import_all(raw_db, sd_dir, manifest)
    wait_until(lambda: settled(raw_db, lines), timeout_s=90, what="verarbeitet")
    assert_sd_matches_manifest(raw_db, manifest, sd_dir)
    assert processor.stop() == 0


def test_mqtt_dann_sd(
    raw_db: RawDb, broker: Broker, tmp_path: Path, start_ingestor, start_processor
):
    sd_dir = tmp_path / "sd"
    start_ingestor(broker)
    wait_connected(raw_db)
    processor = start_processor()
    manifest = run_scenario(
        SCENARIOS["lost_end_then_sd"],
        seed=11,
        pace=Pace.FAST,
        speed=25.0,
        mqtt=MqttOptions(broker.host, broker.port, persistent_session=False),
        sd_dir=sd_dir,
    )
    wait_until(lambda: settled(raw_db, len(manifest.sent)), timeout_s=60, what="MQTT")
    assert_db_matches_manifest(raw_db, manifest)
    with raw_db.connect() as conn:
        before = conn.execute(
            "SELECT run_id, is_placeholder, state FROM runs ORDER BY run_id"
        ).fetchall()
    # Start der ersten Messreihe verloren (Platzhalter), Ende der zweiten verloren.
    assert [(r[1], r[2]) for r in before] == [(True, "finished"), (False, "running")]

    lines = import_all(raw_db, sd_dir, manifest)
    wait_until(lambda: settled(raw_db, len(manifest.sent) + lines), timeout_s=60)
    assert_sd_matches_manifest(raw_db, manifest, sd_dir, mqtt_delivered=True)
    with raw_db.connect() as conn:
        after = conn.execute(
            "SELECT run_id, is_placeholder, state, sd_imported_at IS NOT NULL FROM runs"
            " ORDER BY run_id"
        ).fetchall()
    assert [(r[1], r[2], r[3]) for r in after] == [
        (False, "finished", True),
        (False, "finished", True),
    ]
    assert raw_db.scalar("SELECT status FROM imports") == "complete"
    assert processor.stop() == 0
