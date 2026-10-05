"""Geordnetes Beenden der Dienste (ADR 0004, Anforderungen an die Umsetzung).

``docker compose stop`` schickt SIGTERM, Strg+C im Terminal SIGINT (auch unter Windows).
Beide setzen nur ein ``threading.Event``; der Dienst prüft es und räumt selbst auf. Im
Signal-Handler wird bewusst nicht geloggt (Sperren des Loggings).
"""

import signal
import threading

_STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT)


def install_stop_handlers(stop: threading.Event | None = None) -> threading.Event:
    """SIGTERM und SIGINT setzen ``stop``; nur im Haupt-Thread aufrufen."""
    event = stop if stop is not None else threading.Event()

    def handler(_signum: int, _frame: object) -> None:
        event.set()

    for sig in _STOP_SIGNALS:
        signal.signal(sig, handler)
    return event
