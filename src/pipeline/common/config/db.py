"""Zugangsdaten der Datenbanken aus Umgebungsvariablen bzw. ``.env``.

``user``/``password`` sind die Rolle des Dienstes (``RAW_DB_USER=processor`` …); nur in
``pipeline.migrate`` ist es der Superuser des Containers. Host und Port stehen in
``network``.
"""

from enum import StrEnum
from typing import Annotated, ClassVar

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

# Mindestlänge: Eine leere Variable (z. B. aus .env.example) würde sonst beim Bootstrap
# das Passwort der Rolle löschen, und die Rolle könnte sich nicht mehr anmelden.
PASSWORD_MIN_LENGTH = 6

Password = Annotated[SecretStr, Field(min_length=PASSWORD_MIN_LENGTH)]


class Target(StrEnum):
    RAW = "raw"
    RESULTS = "results"


class DbSettings(BaseSettings):
    target: ClassVar[Target]

    name: str
    user: str
    password: Password


class RawDbSettings(DbSettings):
    model_config = SettingsConfigDict(
        env_prefix="RAW_DB_", env_file=".env", extra="ignore"
    )
    target = Target.RAW


class ResultsDbSettings(DbSettings):
    model_config = SettingsConfigDict(
        env_prefix="RESULTS_DB_", env_file=".env", extra="ignore"
    )
    target = Target.RESULTS
