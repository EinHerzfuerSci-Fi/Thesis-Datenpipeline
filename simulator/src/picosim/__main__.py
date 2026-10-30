"""Kommandozeile: ``uv run picosim --help``."""

import json
import logging
import signal
import threading
from pathlib import Path
from typing import Annotated, NoReturn

import typer

from picosim.device import DEFAULT_PROFILE, DEFAULT_PROFILES, PicoConfig, Profile
from picosim.manifest import Manifest
from picosim.scenarios import SCENARIOS
from picosim.scheduler import Pace
from picosim.world import MqttOptions, listen, run_scenario

log = logging.getLogger("picosim")

app = typer.Typer(add_completion=False, no_args_is_help=True)

Host = Annotated[str, typer.Option(envvar="MQTT_HOST", help="Broker")]
Port = Annotated[int, typer.Option(envvar="MQTT_PORT", help="Port des Brokers")]
Seed = Annotated[int, typer.Option(help="Seed für Geräte-IDs und Messwerte")]
StateDir = Annotated[
    Path,
    typer.Option(help="Flash-Zähler (boot, run) der Picos; überlebt mehrere Läufe"),
]
CleanSession = Annotated[
    bool,
    typer.Option(
        help="Picos ohne persistente MQTT-Session (keine alten Befehle beim Boot)"
    ),
]


@app.callback()
def main(verbose: Annotated[bool, typer.Option("--verbose", "-v")] = False) -> None:
    """Simulierte Picos für Entwicklung und Tests der Datenpipeline."""
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(levelname)s %(name)s %(message)s",
    )


@app.command("list")
def list_scenarios() -> None:
    """Szenarien auflisten."""
    width = max(len(name) for name in SCENARIOS)
    for name, scn in SCENARIOS.items():
        typer.echo(f"{name:<{width}}  {scn.duration_s:>6.0f} s  {scn.description}")


@app.command()
def run(
    scenario: Annotated[str, typer.Argument(help="Name, siehe `picosim list`")],
    pace: Annotated[Pace, typer.Option(help="Tempo der Simulationszeit")] = Pace.REALTIME,
    speed: Annotated[float, typer.Option(help="Faktor für --pace fast")] = 10.0,
    host: Host = "localhost",
    port: Port = 1883,
    offline: Annotated[
        bool, typer.Option(help="Ohne Broker; nur Manifest bzw. Dump schreiben")
    ] = False,
    seed: Seed = 0,
    state_dir: StateDir = Path(".picosim"),
    clean_session: CleanSession = False,
    manifest: Annotated[Path | None, typer.Option(help="Manifest als JSON")] = None,
    dump: Annotated[Path | None, typer.Option(help="Alle Nachrichten als JSONL")] = None,
    sd_dir: Annotated[
        Path | None,
        typer.Option(help="SD-Dateien der Picos hierhin schreiben (nie nach data/)"),
    ] = None,
) -> None:
    """Szenario ausführen, gegen den Broker oder mit --offline im Prozess."""
    scn = SCENARIOS.get(scenario)
    if scn is None:
        typer.echo(f"Unbekanntes Szenario {scenario!r}, siehe `picosim list`", err=True)
        raise typer.Exit(code=2)
    mqtt = (
        None if offline else MqttOptions(host, port, persistent_session=not clean_session)
    )
    try:
        result = run_scenario(
            scn,
            seed=seed,
            pace=pace,
            speed=speed,
            mqtt=mqtt,
            state_dir=state_dir,
            sd_dir=sd_dir,
        )
    except (ConnectionError, OSError, RuntimeError) as exc:
        _fail(exc)
    _write_outputs(result, manifest, dump)
    if sd_dir is not None:
        log.info("SD-Dateien: %d unter %s", len(result.sd_files), sd_dir)
    log.info(
        "fertig: %s", ", ".join(f"{k} {n}" for k, n in sorted(result.counts().items()))
    )


@app.command("listen")
def listen_cmd(
    devices: Annotated[int, typer.Option(min=1, help="Anzahl Picos")] = 1,
    sample_ms: Annotated[
        int, typer.Option(min=100, help="Messintervall des Standardprofils")
    ] = 1000,
    default_dur: Annotated[int, typer.Option(help="Dauer bei dur = null, in s")] = 600,
    host: Host = "localhost",
    port: Port = 1883,
    seed: Seed = 0,
    state_dir: StateDir = Path(".picosim"),
    clean_session: CleanSession = False,
    manifest: Annotated[Path | None, typer.Option(help="Manifest als JSON")] = None,
) -> None:
    """Picos in Echtzeit, die auf Befehle der echten Laptop-CLI warten (Strg+C beendet)."""
    config = PicoConfig(
        profiles={
            **DEFAULT_PROFILES,
            DEFAULT_PROFILE: Profile(sample_interval_ms=sample_ms),
        },
        default_dur_s=default_dur,
    )
    mqtt = MqttOptions(host, port, persistent_session=not clean_session)
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_args: stop.set())
    try:
        result = listen(
            config, devices, seed=seed, mqtt=mqtt, state_dir=state_dir, stop=stop
        )
    except (ConnectionError, OSError, RuntimeError) as exc:
        _fail(exc)
    _write_outputs(result, manifest, None)


def _fail(exc: Exception) -> NoReturn:
    typer.echo(f"Fehler: {exc}", err=True)
    raise typer.Exit(code=1) from exc


def _write_outputs(result: Manifest, manifest: Path | None, dump: Path | None) -> None:
    if manifest is not None:
        manifest.write_text(
            json.dumps(result.to_json(), indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
    if dump is not None:
        with dump.open("w", encoding="utf-8") as f:
            for s in result.sent:
                line = {
                    "t": s.t,
                    "sender": s.sender,
                    "topic": s.topic,
                    "retain": s.retain,
                    "will": s.will,
                    "expect": s.expect.to_json(),
                    "payload": s.payload.decode(errors="replace"),
                }
                f.write(json.dumps(line, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    app()
