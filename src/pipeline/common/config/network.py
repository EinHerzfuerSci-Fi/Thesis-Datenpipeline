"""Hosts und Ports der Pipeline aus Umgebungsvariablen (``MQTT_HOST``, ``RAW_DB_PORT`` …).

Die Standardwerte passen zum lokalen Start außerhalb von Docker (Port-Freigaben in
``compose.yaml``); im Container setzt ``compose.yaml`` die Werte.
"""

from pydantic_settings import BaseSettings, SettingsConfigDict

from pipeline.common.config.db import Target


class NetworkSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    mqtt_host: str = "localhost"
    mqtt_port: int = 1883
    raw_db_host: str = "localhost"
    raw_db_port: int = 5432
    results_db_host: str = "localhost"
    results_db_port: int = 5433
    metrics_port: int = 8000
    # HTTP-Port der Befehls-Bridge, nur im Compose-Netz (ADR 0011, E).
    cmd_bridge_port: int = 8080

    def db_address(self, target: Target) -> tuple[str, int]:
        if target is Target.RAW:
            return self.raw_db_host, self.raw_db_port
        return self.results_db_host, self.results_db_port
