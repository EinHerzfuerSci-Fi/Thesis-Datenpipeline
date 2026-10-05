import os

import pytest

from pipeline.common.config import ConfigError, load
from pipeline.common.config.db import RawDbSettings, ResultsDbSettings, Target
from pipeline.common.config.network import NetworkSettings
from pipeline.migrate import MigrateRawDbSettings


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch, tmp_path):
    """Ohne die echte .env und ohne Variablen aus der Shell laden."""
    monkeypatch.chdir(tmp_path)
    for prefix in ("RAW_DB_", "RESULTS_DB_", "MQTT_", "METRICS_"):
        for name in [n for n in os.environ if n.startswith(prefix)]:
            monkeypatch.delenv(name)


def test_network_standardwerte_und_umgebung(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("RAW_DB_HOST", "db-raw")
    network = load(NetworkSettings)

    assert network.db_address(Target.RAW) == ("db-raw", 5432)
    assert network.db_address(Target.RESULTS) == ("localhost", 5433)
    assert (network.mqtt_host, network.mqtt_port, network.metrics_port) == (
        "localhost",
        1883,
        8000,
    )


def test_db_settings_je_datenbank(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("RAW_DB_NAME", "rohdaten")
    monkeypatch.setenv("RAW_DB_USER", "processor")
    monkeypatch.setenv("RAW_DB_PASSWORD", "geheim")

    raw = load(RawDbSettings)

    assert (raw.name, raw.user, raw.target) == ("rohdaten", "processor", Target.RAW)
    assert raw.password.get_secret_value() == "geheim"
    # Die Ergebnis-DB wird nur geladen, wo sie gebraucht wird.
    with pytest.raises(ConfigError, match="RESULTS_DB_NAME"):
        load(ResultsDbSettings)


def test_fehler_nennt_namen_aber_keine_werte(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("RAW_DB_NAME", "rohdaten")
    monkeypatch.setenv("RAW_DB_USER", "pipeline")
    monkeypatch.setenv("RAW_DB_PASSWORD", "streng-geheim")

    with pytest.raises(ConfigError) as info:
        load(MigrateRawDbSettings)

    message = str(info.value)
    assert "RAW_DB_MIGRATOR_PASSWORD" in message
    assert "RAW_DB_GRAFANA_RO_PASSWORD" in message
    assert "streng-geheim" not in message


def test_passwort_mindestlaenge(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("RAW_DB_NAME", "rohdaten")
    monkeypatch.setenv("RAW_DB_USER", "processor")
    monkeypatch.setenv("RAW_DB_PASSWORD", "")

    with pytest.raises(ConfigError, match=r"RAW_DB_PASSWORD \(mindestens 6 Zeichen\)"):
        load(RawDbSettings)

    monkeypatch.setenv("RAW_DB_PASSWORD", "abcdef")
    assert load(RawDbSettings).password.get_secret_value() == "abcdef"


def test_mqtt_anmeldung_standardmaessig_pflicht():
    from pipeline.common.config.mqtt import MqttSettings

    with pytest.raises(ConfigError, match="MQTT_AUTH=on braucht MQTT_USERNAME"):
        load(MqttSettings)


def test_mqtt_anmeldung(monkeypatch: pytest.MonkeyPatch):
    from pipeline.common.config.mqtt import MqttSettings

    monkeypatch.setenv("MQTT_USERNAME", "ingestor")
    monkeypatch.setenv("MQTT_PASSWORD", "geheim-genug")
    settings = load(MqttSettings)
    assert settings.auth == "on"
    assert settings.username == "ingestor"


def test_mqtt_ohne_anmeldung(monkeypatch: pytest.MonkeyPatch):
    from pipeline.common.config.mqtt import MqttSettings

    monkeypatch.setenv("MQTT_AUTH", "off")
    assert load(MqttSettings).username is None
