"""Gemeinsame Fixtures: Szenarien im Prozess ausführen, Nachrichten gegen die Spec prüfen."""

import copy
import json
import os
from collections.abc import Callable, Iterator
from functools import cache
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator
from jsonschema.protocols import Validator

from picosim import topics
from picosim.manifest import Manifest
from picosim.scenarios import SCENARIOS
from picosim.world import MqttOptions, run_scenario

# JSON-Schemas aus dem Submodul des Spec-Repos.
SCHEMA_DIR = (
    Path(__file__).resolve().parents[2] / "external" / "Thesis-Datenspec" / "schemas"
)
# Fester Start, damit Läufe byte-gleich sind: 2026-10-01 00:00:00 UTC.
START = 1_790_812_800.0
# Ohne soak_1h: 105.000 data-Nachrichten sind für jeden Testlauf zu viel.
FAST_SCENARIOS = sorted(name for name in SCENARIOS if not name.startswith("soak"))


def _strict(schema: Any) -> Any:
    """Kopie des Schemas, die unbekannte Schlüssel ablehnt.

    Die erzeugten Schemas erlauben zusätzliche Schlüssel; ein Tippfehler im Simulator
    (z. B. ``n_date``) fiele sonst nicht auf.
    """
    schema = copy.deepcopy(schema)

    def walk(node: Any, partial: bool = False) -> None:
        if isinstance(node, dict):
            if (
                "properties" in node
                and "additionalProperties" not in node
                and not partial
            ):
                node["additionalProperties"] = False
            for key, value in node.items():
                # if/then/else nennen nur einzelne Felder (z. B. ref_seq bei alert, seit
                # Spec 0.5.0); dort würde additionalProperties alles andere ablehnen.
                walk(value, key in {"if", "then", "else"})
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(schema)
    return schema


@cache
def validator(kind: str) -> Validator:
    schema = json.loads((SCHEMA_DIR / f"{kind}.schema.json").read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(_strict(schema))


def schema_errors(topic: str, payload: bytes) -> list[str]:
    """Fehler einer Nachricht gegen das Schema ihres Topics; leer = gültig."""
    name = topics.kind_of(topic)
    if name is None:
        return [f"unbekanntes Topic {topic}"]
    if name == "status":
        ok = payload in (topics.STATUS_ONLINE, topics.STATUS_OFFLINE)
        return [] if ok else [f"status {payload!r}"]
    message = json.loads(payload)
    kind = "cmd" if name == "cmd_all" else name
    if message.get("k") != kind:
        return [f"k = {message.get('k')!r} auf Topic {name}"]
    return [
        f"{'/'.join(map(str, e.absolute_path))}: {e.message}"
        for e in validator(kind).iter_errors(message)
    ]


@cache
def _offline(name: str, seed: int) -> Manifest:
    return run_scenario(SCENARIOS[name], seed=seed, start=START)


@pytest.fixture
def offline() -> Callable[..., Manifest]:
    """Szenario im Prozess, ohne Broker; Ergebnisse werden pro Testlauf zwischengespeichert."""

    def run(name: str, seed: int = 0) -> Manifest:
        return _offline(name, seed)

    return run


@pytest.fixture(scope="session")
def mqtt_broker() -> Iterator[MqttOptions]:
    """Broker für Integrationstests: ``PICOSIM_TEST_MQTT=host:port`` oder Mosquitto im
    Container mit der Konfiguration aus ``infra/mosquitto/``."""
    address = os.environ.get("PICOSIM_TEST_MQTT")
    if address:
        host, _, port = address.rpartition(":")
        yield MqttOptions(host, int(port), persistent_session=False)
        return
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.waiting_utils import wait_for_logs

    conf = Path(__file__).resolve().parents[2] / "infra" / "mosquitto" / "mosquitto.conf"
    container = (
        DockerContainer("eclipse-mosquitto:2.1.2-alpine")
        .with_volume_mapping(str(conf), "/mosquitto/config/mosquitto.conf", "ro")
        .with_exposed_ports(1883)
    )
    with container:
        wait_for_logs(container, "running")
        yield MqttOptions(
            container.get_container_host_ip(),
            int(container.get_exposed_port(1883)),
            persistent_session=False,
        )


def pytest_generate_tests(metafunc: pytest.Metafunc) -> None:
    """Tests mit dem Argument ``scenario_name`` laufen für jedes Szenario außer soak."""
    if "scenario_name" in metafunc.fixturenames:
        metafunc.parametrize("scenario_name", FAST_SCENARIOS)


@pytest.fixture
def check_schema() -> Callable[[str, bytes], list[str]]:
    return schema_errors
