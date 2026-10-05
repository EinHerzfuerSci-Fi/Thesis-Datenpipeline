"""Anmeldung am Broker aus Umgebungsvariablen (docs/adr/0007-mqtt-zugriff.md).

``MQTT_AUTH`` (``on``/``off``) wie beim Broker; bei ``on`` braucht der Dienst
``MQTT_USERNAME`` und ``MQTT_PASSWORD``. Host und Port stehen in ``network``.
"""

from typing import Literal, Self

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from pipeline.common.config.db import PASSWORD_MIN_LENGTH


class MqttSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="MQTT_", env_file=".env", extra="ignore")

    auth: Literal["on", "off"] = "on"
    username: str | None = None
    password: SecretStr | None = Field(default=None, min_length=PASSWORD_MIN_LENGTH)

    @model_validator(mode="after")
    def _credentials_when_auth(self) -> Self:
        if self.auth == "on" and (not self.username or self.password is None):
            msg = "MQTT_AUTH=on braucht MQTT_USERNAME und MQTT_PASSWORD"
            raise ValueError(msg)
        return self
