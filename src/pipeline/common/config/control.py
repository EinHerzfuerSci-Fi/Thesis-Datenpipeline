"""Einstellungen für das Senden von Befehlen (docs/adr/0011-befehls-bridge.md).

- ``CMD_EXPIRY_S``: Message Expiry jedes Befehls in Sekunden (F-a), Bridge und CLI
- ``CMD_BRIDGE_TOKEN``: Bearer-Token, mit dem Grafana die Bridge aufruft (E)
"""

from typing import Annotated

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

# Das Token schützt das Senden von Befehlen; kürzer wäre leicht zu erraten.
TOKEN_MIN_LENGTH = 16


class ControlSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="CMD_", env_file=".env", extra="ignore")

    # Mindestens 1,5-mal den Keepalive des Picos plus Wiederverbindung (ADR 0011, F-a).
    expiry_s: Annotated[int, Field(gt=0)] = 60


class CmdBridgeSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="CMD_BRIDGE_", env_file=".env", extra="ignore"
    )

    token: Annotated[SecretStr, Field(min_length=TOKEN_MIN_LENGTH)]
