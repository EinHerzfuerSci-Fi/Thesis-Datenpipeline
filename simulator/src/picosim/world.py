"""Aufbau einer simulierten Welt und Ausführen von Szenarien bzw. ``listen``."""

import logging
import random
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import IO

from picosim.bus import Bus, MemoryBus, MqttBus
from picosim.device import PicoConfig, SimPico
from picosim.flash import Flash, lock_state_dir
from picosim.laptop import Laptop
from picosim.manifest import Manifest
from picosim.scenarios import Scenario
from picosim.scheduler import Action, Pace, Scheduler
from picosim.sd import SdSink
from picosim.sd import Split as SdSplit

log = logging.getLogger(__name__)

# Picos starten leicht versetzt, wie beim Einschalten von Hand.
BOOT_STAGGER_S = 0.05


@dataclass(frozen=True)
class MqttOptions:
    host: str = "localhost"
    port: int = 1883
    persistent_session: bool = True


@dataclass
class World:
    scheduler: Scheduler
    bus: Bus
    picos: list[SimPico]
    laptop: Laptop
    manifest: Manifest
    start: float
    state_lock: IO[str] | None = None
    sd: SdSink | None = None
    """SD-Karten der Picos; ``None`` ohne ``sd_dir``."""

    def at(self, t: float, action: Action) -> None:
        """``action`` zur Szenariozeit ``t`` (Sekunden ab Start) ausführen."""
        self.scheduler.at(self.start + t, action)

    def power_on_all(self) -> None:
        for i, pico in enumerate(self.picos):
            self.at(i * BOOT_STAGGER_S, pico.power_on)

    def power_off_all(self) -> None:
        for pico in self.picos:
            pico.power_off()

    def close(self) -> None:
        self.power_off_all()
        self.bus.close()
        if self.state_lock is not None:
            self.state_lock.close()


def build_world(
    name: str,
    configs: list[PicoConfig],
    *,
    seed: int,
    start: float,
    pace: Pace,
    speed: float = 1.0,
    mqtt: MqttOptions | None = None,
    state_dir: Path | None = None,
    sd: SdSink | None = None,
) -> World:
    """Welt mit einem Pico pro Eintrag in ``configs``; ``mqtt = None`` → Bus im Prozess,
    ``sd`` → die Picos schreiben zusätzlich JSONL-Dateien (ADR 0012, F)."""
    state_lock = lock_state_dir(state_dir) if state_dir is not None else None
    scheduler = Scheduler(start, pace, speed)
    bus: Bus
    if mqtt is None:
        bus = MemoryBus(scheduler)
    else:
        bus = MqttBus(
            scheduler, mqtt.host, mqtt.port, persistent_session=mqtt.persistent_session
        )
    manifest = Manifest(name, seed, start)
    picos: list[SimPico] = []
    for index, config in enumerate(configs):
        pico = SimPico(index, seed, config, scheduler, bus, manifest, sd=sd)
        pico.flash = Flash.load(state_dir, pico.dev)
        picos.append(pico)
    laptop = Laptop(bus, random.Random(f"picosim:{seed}:laptop"), lambda: picos, manifest)
    return World(scheduler, bus, picos, laptop, manifest, start, state_lock, sd)


def run_scenario(
    scenario: Scenario,
    *,
    seed: int = 0,
    start: float | None = None,
    pace: Pace = Pace.INSTANT,
    speed: float = 1.0,
    mqtt: MqttOptions | None = None,
    state_dir: Path | None = None,
    sd_dir: Path | None = None,
    sd_split: SdSplit = "boot",
) -> Manifest:
    """Szenario ausführen und das Manifest zurückgeben.

    ``start`` ist die Simulationszeit des Szenariobeginns. Standard: jetzt; im Modus
    ``instant`` so, dass das Szenario jetzt endet. Mit ``sd_dir`` schreiben die Picos ihre
    SD-Dateien dorthin (nur temporäre Ordner, ADR 0012 F1); das Manifest beschreibt sie.
    """
    sd = SdSink(sd_dir, split=sd_split) if sd_dir is not None else None
    if start is None:
        start = time.time() - (scenario.duration_s if pace is Pace.INSTANT else 0.0)
    world = build_world(
        scenario.name,
        list(scenario.devices),
        seed=seed,
        start=start,
        pace=pace,
        speed=speed,
        mqtt=mqtt,
        state_dir=state_dir,
        sd=sd,
    )
    world.power_on_all()
    scenario.script(world)
    end = start + scenario.duration_s
    world.scheduler.at(end, world.power_off_all)
    try:
        world.scheduler.run(until=end)
    finally:
        world.close()
    world.manifest.sent = list(world.bus.sent)
    world.manifest.generated = list(world.bus.generated)
    if sd is not None:
        sd.flush()
        world.manifest.sd_files = list(sd.files)
    return world.manifest


def listen(
    config: PicoConfig,
    devices: int,
    *,
    seed: int,
    mqtt: MqttOptions,
    state_dir: Path | None,
    stop: threading.Event | None = None,
) -> Manifest:
    """Picos in Echtzeit, bis ``stop`` gesetzt ist oder Strg+C; sie folgen Befehlen vom
    echten Laptop."""
    world = build_world(
        "listen",
        [config] * devices,
        seed=seed,
        start=time.time(),
        pace=Pace.REALTIME,
        mqtt=mqtt,
        state_dir=state_dir,
    )
    world.power_on_all()
    for pico in world.picos:
        log.info("Pico %s (%s) bereit", pico.dev, pico.name)
    try:
        world.scheduler.run(stop=stop or threading.Event())
    except KeyboardInterrupt:
        log.info("beendet")
    finally:
        world.close()
    world.manifest.sent = list(world.bus.sent)
    world.manifest.generated = list(world.bus.generated)
    return world.manifest
