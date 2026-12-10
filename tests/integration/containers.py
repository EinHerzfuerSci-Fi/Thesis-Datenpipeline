"""Container für Integrationstests: TimescaleDB, Mosquitto und chrony, Hilfen dazu.

Die Fixtures stehen in ``conftest.py``.
"""

import socket
import struct
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, LiteralString

import psycopg
from pydantic import SecretStr

from pipeline.common.config.db import DbSettings, RawDbSettings, ResultsDbSettings
from pipeline.common.config.network import NetworkSettings
from pipeline.common.db import connect

REPO = Path(__file__).resolve().parents[2]
TIMESCALE_IMAGE = "timescale/timescaledb:2.30.1-pg18"
# Wie db-results in compose.yaml.
POSTGRES_IMAGE = "postgres:18"
MOSQUITTO_IMAGE = "eclipse-mosquitto:2.1.2-alpine"
DB_NAME = "rohdaten"
RESULTS_DB_NAME = "ergebnisse"
SUPERUSER = "pipeline"


# Benutzer des Brokers in Tests mit MQTT_AUTH=on (Passwörter mindestens 6 Zeichen).
MQTT_PICO = "e6614103e7a1b2c3"
MQTT_OTHER_PICO = "aaaaaaaaaaaaaaaa"
MQTT_PASSWORDS = {
    "ingestor": "ingestor-mqtt-pw",
    "laptop": "laptop-mqtt-pw",
    "cmd-bridge": "bridge-mqtt-pw",
    "healthcheck": "health-mqtt-pw",
    MQTT_PICO: "pico-mqtt-pw",
    MQTT_OTHER_PICO: "other-pico-mqtt-pw",
}


def password(role: str) -> str:
    return f"{role}-test-pw"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@dataclass(frozen=True)
class RawDb:
    host: str
    port: int
    container: Any

    def network(self) -> NetworkSettings:
        return NetworkSettings(raw_db_host=self.host, raw_db_port=self.port)

    def settings(self, role: str) -> RawDbSettings:
        return RawDbSettings(name=DB_NAME, user=role, password=SecretStr(password(role)))

    def connect(self, role: str = "migrator", **kwargs: Any) -> psycopg.Connection:
        return connect(self.network(), self.settings(role), autocommit=True, **kwargs)

    def env(self, role: str) -> dict[str, str]:
        """Umgebung für einen Dienst, der sich als ``role`` anmeldet."""
        return {
            "RAW_DB_HOST": self.host,
            "RAW_DB_PORT": str(self.port),
            "RAW_DB_NAME": DB_NAME,
            "RAW_DB_USER": role,
            "RAW_DB_PASSWORD": password(role),
        }

    def pause(self) -> None:
        self.container.get_wrapped_container().pause()

    def unpause(self) -> None:
        self.container.get_wrapped_container().unpause()

    def scalar(self, query: LiteralString, params: tuple[Any, ...] = ()) -> Any:
        with self.connect() as conn:
            row = conn.execute(query, params).fetchone()
        return row[0] if row else None


@dataclass(frozen=True)
class ResultsDb:
    host: str
    port: int
    container: Any

    def network(self) -> NetworkSettings:
        return NetworkSettings(results_db_host=self.host, results_db_port=self.port)

    def settings(self, role: str) -> ResultsDbSettings:
        return ResultsDbSettings(
            name=RESULTS_DB_NAME, user=role, password=SecretStr(password(role))
        )

    def connect(self, role: str = "migrator", **kwargs: Any) -> psycopg.Connection:
        return connect(self.network(), self.settings(role), autocommit=True, **kwargs)

    def env(self, role: str) -> dict[str, str]:
        return {
            "RESULTS_DB_HOST": self.host,
            "RESULTS_DB_PORT": str(self.port),
            "RESULTS_DB_NAME": RESULTS_DB_NAME,
            "RESULTS_DB_USER": role,
            "RESULTS_DB_PASSWORD": password(role),
        }


def wait_for_db(network: NetworkSettings, settings: DbSettings) -> None:
    deadline = time.monotonic() + 60
    while True:
        try:
            with connect(network, settings, connect_timeout=2) as conn:
                conn.execute("SELECT 1")
                return
        except psycopg.OperationalError:
            # Das Image startet PostgreSQL für die Initialisierung einmal kurz und
            # dann endgültig; bis dahin scheitern Verbindungen.
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


@dataclass
class Broker:
    host: str
    port: int
    container: Any

    def restart(self) -> None:
        self.container.get_wrapped_container().restart(timeout=5)
        wait_for_port(self.host, self.port)


def wait_for_port(host: str, port: int) -> None:
    deadline = time.monotonic() + 30
    while True:
        try:
            with socket.create_connection((host, port), timeout=1):
                # Der Port ist schon offen, bevor Mosquitto bereit ist.
                time.sleep(0.3)
                return
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.2)


def start_broker(
    persistence: str | None = None,
    *,
    auth: str | None = None,
    auth_dir: Path | None = None,
) -> Any:
    """Mosquitto-Container auf festem Port.

    Ohne Argumente nur mit ``mosquitto.conf`` (ohne Persistenz, ohne Anmeldung). Mit
    ``persistence`` oder ``auth`` über ``infra/mosquitto/start.sh``; ``auth="on"``
    braucht ``auth_dir`` mit einer Datei ``passwd``.
    """
    from testcontainers.core.container import DockerContainer

    port = free_port()
    mosquitto = REPO / "infra" / "mosquitto"
    container = (
        DockerContainer(MOSQUITTO_IMAGE)
        .with_volume_mapping(
            str(mosquitto / "mosquitto.conf"), "/mosquitto/config/mosquitto.conf", "ro"
        )
        .with_bind_ports(1883, port)
    )
    if persistence is not None or auth is not None:
        container = (
            container.with_volume_mapping(
                str(mosquitto / "start.sh"), "/mosquitto/config/start.sh", "ro"
            )
            .with_volume_mapping(str(mosquitto / "acl"), "/mosquitto/config/acl", "ro")
            .with_env("MQTT_PERSISTENCE", persistence or "none")
            .with_env("MQTT_AUTH", auth or "off")
            .with_command("/bin/sh /mosquitto/config/start.sh")
        )
        if auth_dir is not None:
            container = container.with_volume_mapping(
                str(auth_dir), "/mosquitto/auth", "ro"
            )
    return container, port


# Zeitserver (docs/adr/0010-zeitserver.md)

CHRONY_IMAGE = "thesis-chrony-test"
NTP_EPOCH = 2_208_988_800  # Sekunden von 1900 (NTP) bis 1970 (Unix)


@dataclass(frozen=True)
class NtpAnswer:
    leap: int
    """Leap-Indicator; 3 = Server nicht synchronisiert."""
    stratum: int
    offset_s: float
    """Versatz der Serverzeit zur Uhr des Testrechners."""


def ntp_query(host: str, port: int, timeout: float = 1.0) -> NtpAnswer:
    """SNTP-Abfrage wie ein Pico (RFC 4330): Version 4, Modus Client."""

    def to_seconds(raw: bytes) -> float:
        sec, frac = struct.unpack("!II", raw)
        return sec - NTP_EPOCH + frac / 2**32

    request = bytearray(48)
    request[0] = (4 << 3) | 3
    t1 = time.time()
    request[40:48] = struct.pack("!II", int(t1) + NTP_EPOCH, int((t1 % 1) * 2**32))
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(timeout)
        sock.sendto(request, (host, port))
        data = sock.recv(512)
    t4 = time.time()
    t2, t3 = to_seconds(data[32:40]), to_seconds(data[40:48])
    return NtpAnswer(
        leap=data[0] >> 6, stratum=data[1], offset_s=((t2 - t1) + (t3 - t4)) / 2
    )


def wait_for_ntp(host: str, port: int) -> NtpAnswer:
    deadline = time.monotonic() + 30
    while True:
        try:
            return ntp_query(host, port)
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


def free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def build_chrony_image() -> None:
    """Image aus ``infra/chrony`` bauen; bleibt liegen, damit Läufe den Cache nutzen."""
    from testcontainers.core.image import DockerImage

    DockerImage(REPO / "infra" / "chrony", tag=CHRONY_IMAGE, clean_up=False).build()


def start_chrony(upstream: str) -> tuple[Any, int]:
    """chrony-Container wie in ``compose.yaml``, auf einem freien UDP-Port."""
    from testcontainers.core.container import DockerContainer

    port = free_udp_port()
    chrony = REPO / "infra" / "chrony"
    container = (
        DockerContainer(CHRONY_IMAGE)
        .with_volume_mapping(str(chrony / "chrony.conf"), "/etc/chrony/chrony.conf", "ro")
        .with_volume_mapping(str(chrony / "start.sh"), "/etc/chrony/start.sh", "ro")
        .with_env("NTP_UPSTREAM", upstream)
        .with_bind_ports("123/udp", port)
        .with_command("/bin/sh /etc/chrony/start.sh")
    )
    return container, port
