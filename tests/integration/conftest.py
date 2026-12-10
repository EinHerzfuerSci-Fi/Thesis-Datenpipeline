"""Fixtures für Integrationstests gegen echte Container (Marker ``integration``).

- ``raw_db``: TimescaleDB mit den Migrationen aus ``db/raw/``, vor jedem Test geleert
- ``results_db``: PostgreSQL mit den Migrationen aus ``db/results/``, vor jedem Test geleert
- ``broker``: Mosquitto mit ``infra/mosquitto/``, pro Test neu und auf festem Port
"""

import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from containers import (
    DB_NAME,
    MQTT_PASSWORDS,
    POSTGRES_IMAGE,
    REPO,
    RESULTS_DB_NAME,
    SUPERUSER,
    TIMESCALE_IMAGE,
    Broker,
    RawDb,
    ResultsDb,
    free_port,
    password,
    start_broker,
    wait_for_db,
    wait_for_port,
)
from pydantic import SecretStr
from services import Service, launch

from pipeline.common.config.db import RawDbSettings, ResultsDbSettings
from pipeline.common.mqtt_auth import (
    SERVICE_USERS,
    hash_password_file,
    password_var,
    users_from_env,
)
from pipeline.migrate import (
    MigrateRawDbSettings,
    MigrateResultsDbSettings,
    apply_migrations,
    bootstrap,
)


@pytest.fixture(scope="session")
def raw_db_session() -> Iterator[RawDb]:
    from testcontainers.core.container import DockerContainer

    port = free_port()
    container = (
        DockerContainer(TIMESCALE_IMAGE)
        .with_env("POSTGRES_DB", DB_NAME)
        .with_env("POSTGRES_USER", SUPERUSER)
        .with_env("POSTGRES_PASSWORD", password(SUPERUSER))
        .with_env("TIMESCALEDB_TELEMETRY", "off")
        .with_bind_ports(5432, port)
    )
    with container:
        db = RawDb("127.0.0.1", port, container)
        network = db.network()
        superuser = RawDbSettings(
            name=DB_NAME, user=SUPERUSER, password=SecretStr(password(SUPERUSER))
        )
        wait_for_db(network, superuser)
        # Erst stabil, wenn die Initialisierung durch ist: kurz nachprüfen.
        time.sleep(1)
        wait_for_db(network, superuser)
        settings = MigrateRawDbSettings(
            name=DB_NAME,
            user=SUPERUSER,
            password=SecretStr(password(SUPERUSER)),
            migrator_password=SecretStr(password("migrator")),
            ingestor_password=SecretStr(password("ingestor")),
            processor_password=SecretStr(password("processor")),
            evaluator_password=SecretStr(password("evaluator")),
            grafana_ro_password=SecretStr(password("grafana_ro")),
            cmd_bridge_password=SecretStr(password("cmd_bridge")),
        )
        db_dir = REPO / "db" / "raw"
        bootstrap(network, settings, db_dir)
        apply_migrations(network, settings, db_dir)
        yield db


# Originale und alle Tabellen, die der processor schreibt, dazu clock_corrections (FK auf
# boots); Identity-Spalten wieder ab 1 wie in einer frischen DB.
TRUNCATE_ALL = (
    "TRUNCATE raw_messages, imports, ingest_events, raw_processing, measurements, "
    "tcs_captures, telemetry, alerts, errors, logs, command_acks, commands, "
    "device_status, annotations, run_events, run_tags, run_captures, runs, sessions, "
    "boots, devices, clock_corrections RESTART IDENTITY"
)


@pytest.fixture
def raw_db(raw_db_session: RawDb) -> RawDb:
    """Rohdaten-DB, vor jedem Test geleert (Originale und Tabellen des processor)."""
    with raw_db_session.connect() as conn:
        conn.execute(TRUNCATE_ALL)
    return raw_db_session


@pytest.fixture(scope="session")
def results_db_session() -> Iterator[ResultsDb]:
    from testcontainers.core.container import DockerContainer

    port = free_port()
    container = (
        DockerContainer(POSTGRES_IMAGE)
        .with_env("POSTGRES_DB", RESULTS_DB_NAME)
        .with_env("POSTGRES_USER", SUPERUSER)
        .with_env("POSTGRES_PASSWORD", password(SUPERUSER))
        .with_bind_ports(5432, port)
    )
    with container:
        db = ResultsDb("127.0.0.1", port, container)
        network = db.network()
        superuser = ResultsDbSettings(
            name=RESULTS_DB_NAME, user=SUPERUSER, password=SecretStr(password(SUPERUSER))
        )
        wait_for_db(network, superuser)
        time.sleep(1)
        wait_for_db(network, superuser)
        settings = MigrateResultsDbSettings(
            name=RESULTS_DB_NAME,
            user=SUPERUSER,
            password=SecretStr(password(SUPERUSER)),
            migrator_password=SecretStr(password("migrator")),
            evaluator_password=SecretStr(password("evaluator")),
            grafana_ro_password=SecretStr(password("grafana_ro")),
        )
        db_dir = REPO / "db" / "results"
        bootstrap(network, settings, db_dir)
        apply_migrations(network, settings, db_dir)
        yield db


@pytest.fixture
def results_db(results_db_session: ResultsDb) -> ResultsDb:
    """Ergebnis-DB, vor jedem Test geleert; die Sequenz beginnt wieder bei 1."""
    with results_db_session.connect() as conn:
        conn.execute(
            "TRUNCATE source_comparison_tables, source_comparisons RESTART IDENTITY"
        )
    return results_db_session


@pytest.fixture
def broker() -> Iterator[Broker]:
    container, port = start_broker()
    with container:
        wait_for_port("127.0.0.1", port)
        yield Broker("127.0.0.1", port, container)


@pytest.fixture(scope="session")
def mqtt_auth_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Ordner mit ``passwd`` für ``MQTT_PASSWORDS``, erzeugt wie ``tools/dev.py``."""
    env = {password_var(u): MQTT_PASSWORDS[u] for u in SERVICE_USERS}
    env |= {
        f"MQTT_PICO_{user.upper()}": pw
        for user, pw in MQTT_PASSWORDS.items()
        if user not in SERVICE_USERS
    }
    directory = tmp_path_factory.mktemp("mqtt-auth")
    (directory / "passwd").write_text(hash_password_file(users_from_env(env)))
    return directory


@pytest.fixture
def auth_broker(mqtt_auth_dir: Path) -> Iterator[Broker]:
    """Broker mit MQTT_AUTH=on und den ACLs aus ``infra/mosquitto/acl``."""
    container, port = start_broker(auth="on", auth_dir=mqtt_auth_dir)
    with container:
        wait_for_port("127.0.0.1", port)
        yield Broker("127.0.0.1", port, container)


@pytest.fixture
def start_ingestor(raw_db: RawDb, tmp_path: Path) -> Iterator[Callable[..., Service]]:
    """Ingestor als Subprozess; ohne ``mqtt_env`` mit ``MQTT_AUTH=off`` (Broker der Tests)."""
    started: list[Service] = []

    def start(broker: Broker, mqtt_env: dict[str, str] | None = None) -> Service:
        port = free_port()
        env = raw_db.env("ingestor") | {
            "MQTT_HOST": broker.host,
            "MQTT_PORT": str(broker.port),
            "METRICS_PORT": str(port),
        }
        env |= mqtt_env if mqtt_env is not None else {"MQTT_AUTH": "off"}
        log_path = tmp_path / f"ingestor-{len(started)}.jsonl"
        service = launch("pipeline.ingest_mqtt", env, log_path, port)
        started.append(service)
        return service

    yield start
    for service in started:
        if service.proc.poll() is None:
            service.kill()


@pytest.fixture
def start_processor(raw_db: RawDb, tmp_path: Path) -> Iterator[Callable[[], Service]]:
    """``python -m pipeline.processing`` als Subprozess (Rolle ``processor``)."""
    started: list[Service] = []

    def start() -> Service:
        port = free_port()
        env = raw_db.env("processor") | {"METRICS_PORT": str(port)}
        log_path = tmp_path / f"processor-{len(started)}.jsonl"
        service = launch("pipeline.processing", env, log_path, port)
        started.append(service)
        return service

    yield start
    for service in started:
        if service.proc.poll() is None:
            service.kill()
