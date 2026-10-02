"""Szenario-Katalog. Zeiten in Sekunden ab Szenariobeginn."""

from typing import TYPE_CHECKING

from picosim.device import PicoConfig
from picosim.scenarios import scenario

if TYPE_CHECKING:
    from picosim.world import World


def _run_of(world: World, index: int) -> int:
    run = world.picos[index].run_id
    if run is None:
        msg = f"Pico {index} hat keine laufende Messreihe"
        raise RuntimeError(msg)
    return run


@scenario("happy_path", duration_s=50)
def happy_path(w: World) -> None:
    """1 Pico, Start per Befehl, Ende nach 30 s Dauer."""
    w.at(5, lambda: w.laptop.start(w.picos[0].dev, dur=30))


@scenario("session_three_picos", duration_s=90, devices=3)
def session_three_picos(w: World) -> None:
    """Session mit 3 Picos, Start über thesis/all/cmd, Tags und Annotation."""
    state: dict[str, str] = {}

    def create_session() -> None:
        state["session"] = w.laptop.session("Drei Picos", variety="normal")

    def tag_runs() -> None:
        for i, pico in enumerate(w.picos):
            w.laptop.tag(pico.dev, _run_of(w, i), "distance", f"{10 * (i + 1)}cm")

    w.at(3, create_session)
    w.at(5, lambda: w.laptop.start(dur=60, session=state["session"]))
    w.at(10, tag_runs)
    w.at(20, lambda: w.laptop.annotate("Tür geöffnet", session=state["session"]))


@scenario("manual_stop", duration_s=40)
def manual_stop(w: World) -> None:
    """Start mit Standarddauer (dur = null), Stopp per Befehl nach 15 s."""
    w.at(5, lambda: w.laptop.start(w.picos[0].dev))
    w.at(20, lambda: w.laptop.stop(w.picos[0].dev, _run_of(w, 0)))


@scenario("command_rejections", duration_s=45)
def command_rejections(w: World) -> None:
    """Start während einer laufenden Messreihe und Stopp mit falscher run: beide rejected."""
    dev = w.picos[0].dev
    w.at(5, lambda: w.laptop.start(dev, dur=30))
    w.at(10, lambda: w.laptop.start(dev, dur=30))
    w.at(15, lambda: w.laptop.stop(dev, _run_of(w, 0) + 1))


@scenario("reboot_mid_run", duration_s=60)
def reboot_mid_run(w: World) -> None:
    """Neustart (Watchdog) während einer Messreihe: kein Ende-Datensatz; danach neue Messreihe."""
    dev = w.picos[0].dev
    w.at(5, lambda: w.laptop.start(dev, dur=40))
    w.at(20, lambda: w.picos[0].reboot(delay_s=2.0, reset_cause="WDT"))
    w.at(30, lambda: w.laptop.start(dev, dur=10))


@scenario("unsynced_start", duration_s=120, devices=[PicoConfig(first_sync_s=60.0)])
def unsynced_start(w: World) -> None:
    """Messreihe startet vor der ersten NTP-Synchronisation: ts erst null, dann gesetzt."""
    w.at(5, lambda: w.laptop.start(w.picos[0].dev, dur=100))


@scenario("device_start", duration_s=40)
def device_start(w: World) -> None:
    """Start am Gerät ohne Befehl (cmd_id = null, unbegrenzt), Stopp am Gerät."""
    w.at(5, lambda: w.picos[0].start_run(dur=None))
    w.at(25, lambda: w.picos[0].end_run("manual"))


@scenario("alerts_and_errors", duration_s=180)
def alerts_and_errors(w: World) -> None:
    """Temperatur über der Schwelle (alert raised/cleared), Ausfälle von DS18B20 und DHT22,
    einmal der DS18B20-Einschaltwert 85,0 °C."""
    pico = w.picos[0]

    def set_temperature(value: float) -> None:
        pico.environment.base_t = value

    w.at(5, lambda: w.laptop.start(pico.dev, dur=160))
    w.at(30, lambda: set_temperature(31.5))
    w.at(45, lambda: setattr(pico.sensors, "power_on_reading", True))
    w.at(60, lambda: pico.fail_sensor("ds18b20", 20))
    w.at(90, lambda: set_temperature(22.0))
    w.at(120, lambda: pico.fail_sensor("dht22", 10))


@scenario(
    "soak_1h",
    duration_s=3600,
    devices=[PicoConfig(sample_interval_ms=100) for _ in range(3)],
)
def soak_1h(w: World) -> None:
    """3 Picos mit 10 Hz eine Stunde lang; gedacht für --pace instant."""
    w.at(5, lambda: w.laptop.start(dur=3500))
