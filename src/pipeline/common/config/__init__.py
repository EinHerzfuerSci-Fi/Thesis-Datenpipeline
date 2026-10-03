"""Konfiguration der Pipeline, siehe docs/adr/0004-logging.md (E2).

- ``pipeline``: Einstellungen der Pipeline als Konstanten
- ``network``: Hosts und Ports aus Umgebungsvariablen
- ``db``: Zugangsdaten der Datenbanken aus Umgebungsvariablen bzw. ``.env``
"""

from pydantic import ValidationError
from pydantic_core import ErrorDetails
from pydantic_settings import BaseSettings


class ConfigError(Exception):
    """Einstellungen fehlen oder sind ungültig."""


def load[S: BaseSettings](settings_cls: type[S]) -> S:
    """Settings aus der Umgebung laden; Fehler nennen nur Namen, keine Werte."""
    try:
        return settings_cls()
    except ValidationError as exc:
        # pydantic gibt sonst die eingelesenen Werte mit aus, darunter Passwörter.
        prefix = settings_cls.model_config.get("env_prefix", "")
        problems = ", ".join(
            f"{prefix}{err['loc'][0]}".upper() + f" ({_reason(err)})"
            for err in exc.errors(include_input=False)
        )
        msg = f"Fehlende oder ungültige Einstellungen: {problems}"
        raise ConfigError(msg) from None


def _reason(err: ErrorDetails) -> str:
    match err["type"]:
        case "missing":
            return "fehlt"
        case "too_short" | "string_too_short":
            return f"mindestens {err.get('ctx', {}).get('min_length')} Zeichen"
        case _:
            return err["msg"]
