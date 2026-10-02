"""Benannte, geseedete Szenarien in Python.

Ein Szenario legt die Picos fest und plant mit ``world.at(t, …)`` Aktionen zur
Szenariozeit ``t`` (Sekunden ab Start). Alle Picos werden zu Beginn eingeschaltet und am
Ende ausgeschaltet (Last Will ``offline``).
"""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from picosim.device import PicoConfig

if TYPE_CHECKING:
    from picosim.world import World

type Script = Callable[[World], None]


@dataclass(frozen=True)
class Scenario:
    name: str
    description: str
    duration_s: float
    devices: tuple[PicoConfig, ...]
    script: Script


SCENARIOS: dict[str, Scenario] = {}


def scenario(
    name: str, *, duration_s: float, devices: int | Sequence[PicoConfig] = 1
) -> Callable[[Script], Script]:
    """Registriert ein Skript als Szenario; die Beschreibung ist sein Docstring."""
    configs = (
        tuple(PicoConfig() for _ in range(devices))
        if isinstance(devices, int)
        else tuple(devices)
    )

    def register(script: Script) -> Script:
        if name in SCENARIOS:
            msg = f"Szenario {name!r} doppelt"
            raise ValueError(msg)
        description = " ".join((script.__doc__ or "").split())
        SCENARIOS[name] = Scenario(name, description, duration_s, configs, script)
        return script

    return register


# Registriert die Szenarien; steht am Ende, weil catalog `scenario` von hier importiert.
from picosim.scenarios import catalog as catalog  # noqa: E402
