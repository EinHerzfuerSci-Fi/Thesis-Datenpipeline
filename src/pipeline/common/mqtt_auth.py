"""Benutzer des Brokers aus ``.env`` (docs/adr/0007-mqtt-zugriff.md).

``uv run tools/dev.py mqtt-users`` liest die Passwörter aus der Umgebung bzw. ``.env``,
lässt sie von ``mosquitto_passwd`` im Broker-Image hashen und schreibt
``data/mqtt/passwd``. Der Klartext geht nur über stdin an den Container, nie in eine
Datei.

Benutzer:

- ``ingestor``, ``laptop``, ``cmd-bridge``, ``healthcheck``: ``MQTT_<NAME>_PASSWORD``
  (``-`` im Namen wird ``_``, z. B. ``MQTT_CMD_BRIDGE_PASSWORD``)
- ein Benutzer je Pico: ``MQTT_PICO_<DEVICE_ID>=<passwort>``, Benutzername ist die
  ``device_id`` in Kleinbuchstaben (16 Hex-Zeichen)
"""

import re
import subprocess
from collections.abc import Mapping

from pipeline.common.config.db import PASSWORD_MIN_LENGTH

MOSQUITTO_IMAGE = "eclipse-mosquitto:2.1.2-alpine"
SERVICE_USERS = ("ingestor", "laptop", "cmd-bridge", "healthcheck")
PICO_PREFIX = "MQTT_PICO_"
_DEVICE_ID = re.compile(r"[0-9a-f]{16}")


def password_var(user: str) -> str:
    """Umgebungsvariable mit dem Passwort eines Dienst-Benutzers."""
    return f"MQTT_{user.upper().replace('-', '_')}_PASSWORD"


class MqttUsersError(Exception):
    """Benutzer oder Passwörter fehlen bzw. sind ungültig."""


def users_from_env(env: Mapping[str, str]) -> dict[str, str]:
    """Benutzer → Passwort aus Umgebungsvariablen; Fehler nennen nur Namen, keine Werte."""
    users: dict[str, str] = {}
    problems: list[str] = []
    for name in SERVICE_USERS:
        var = password_var(name)
        users[name] = env.get(var, "")
        if not users[name]:
            problems.append(f"{var} fehlt")
    for var, value in sorted(env.items()):
        if not var.upper().startswith(PICO_PREFIX):
            continue
        device_id = var[len(PICO_PREFIX) :].lower()
        if not _DEVICE_ID.fullmatch(device_id):
            problems.append(f"{var}: nach {PICO_PREFIX} müssen 16 Hex-Zeichen folgen")
            continue
        users[device_id] = value
    for user, value in users.items():
        if value and len(value) < PASSWORD_MIN_LENGTH:
            problems.append(
                f"Passwort von {user}: mindestens {PASSWORD_MIN_LENGTH} Zeichen"
            )
        if "\n" in value or "\r" in value:
            problems.append(f"Passwort von {user}: keine Zeilenumbrüche")
    if problems:
        raise MqttUsersError("; ".join(problems))
    return users


def hash_password_file(users: Mapping[str, str], image: str = MOSQUITTO_IMAGE) -> str:
    """Inhalt der Passwortdatei: ``mosquitto_passwd -U`` im Container, Klartext per stdin."""
    plain = "".join(f"{user}:{password}\n" for user, password in users.items())
    script = "umask 077 && cat > /tmp/p && mosquitto_passwd -U /tmp/p && cat /tmp/p"
    # Fester Befehl; nur image ist Parameter (Konstante bzw. Test).
    result = subprocess.run(  # noqa: S603
        ["docker", "run", "--rm", "-i", "--entrypoint", "sh", image, "-c", script],  # noqa: S607
        input=plain,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        msg = f"mosquitto_passwd gescheitert: {result.stderr.strip()}"
        raise MqttUsersError(msg)
    lines = [line for line in result.stdout.splitlines() if line.strip()]
    if len(lines) != len(users) or not all(
        line.split(":", 1)[1].startswith("$") for line in lines
    ):
        msg = "mosquitto_passwd lieferte keine gehashte Datei"
        raise MqttUsersError(msg)
    return "\n".join(lines) + "\n"
