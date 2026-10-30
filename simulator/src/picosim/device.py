"""Ein simulierter Pico: Zustandsautomat, Zähler, Datensätze, Befehle.

Bildet das von außen sichtbare Verhalten nach (``architecture.md`` §3, §4.3, §5):

- ``boot`` und ``run`` zählen im Flash, ``seq`` pro Typ: ``data`` pro Messreihe ab 0,
  alle anderen Typen pro Boot.
- Höchstens eine laufende Messreihe; der Pico überwacht ihre Dauer selbst.
- Ein Neustart beendet eine laufende Messreihe ohne Ende-Datensatz.
- Jeder empfangene Befehl wird mit ``ack`` beantwortet.

Störungen (``plan-simulator.md`` §6): Regeln in :attr:`SimPico.faults` verändern erzeugte
Datensätze vor dem Senden; Verbindungsabbruch mit Puffer, ``run`` über einen Neustart,
falsche ROM, zweites Ack und zweite ``info`` sind Methoden des Picos.
"""

import hashlib
import json
import logging
import random
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from picosim import faults, topics
from picosim.bus import Bus, PicoLink, Sent
from picosim.clock import PicoClock
from picosim.faults import OK, Expect, FaultPlan, Outgoing
from picosim.flash import Flash
from picosim.manifest import BootTruth, Manifest, RunTruth
from picosim.scheduler import Scheduler
from picosim.sd import SdSink
from picosim.sensors import (
    LED_IDS,
    LED_PEAK_NM,
    Capture,
    Environment,
    SensorConfig,
    Sensors,
    Step,
    dark,
    gated,
)

log = logging.getLogger(__name__)

SCHEMA_VERSION = 3
"""Wert von ``v`` in jedem Datensatz, wie die Firmware ab Spec 0.6.0."""


@dataclass(frozen=True)
class Alarm:
    id: str
    quantity: str
    """``t`` oder ``rh`` des DHT22."""
    threshold: float
    above: bool
    hysteresis: float
    sev: str = "warn"


DEFAULT_ALARMS = (
    Alarm("temp_high", "t", 30.0, above=True, hysteresis=0.5),
    Alarm("temp_low", "t", 10.0, above=False, hysteresis=0.5),
    Alarm("humidity_high", "rh", 0.80, above=True, hysteresis=0.02),
)


@dataclass(frozen=True)
class Profile:
    """Messprofil; ``cfg`` im run-Start (Spec 0.4.0, Schritte seit 0.6.0)."""

    sample_interval_ms: int = 1000
    capture: Capture = field(default_factory=Capture)

    def cfg(self) -> dict[str, Any]:
        return {
            "sample_interval_ms": self.sample_interval_ms,
            "capture": {
                "captures": [
                    {
                        "ill": step.ill,
                        "gap_ms": step.gap_ms,
                        "settle_ms": step.settle_ms,
                        "delay_ms": step.delay_ms,
                        "on_ms": step.on_ms,
                    }
                    for step in self.capture.steps
                ],
                "gain_control": {
                    "mode": self.capture.gain_mode,
                    "stages": (
                        None
                        if self.capture.gain_stages is None
                        else list(self.capture.gain_stages)
                    ),
                },
            },
        }


DEFAULT_PROFILE = "standard"
DEFAULT_PROFILES: dict[str, Profile] = {
    DEFAULT_PROFILE: Profile(),
    "fast_nir": Profile(
        sample_interval_ms=250,
        capture=Capture(steps=(dark(gap_ms=20), Step("nir", on_ms=20))),
    ),
    "agc_dark": Profile(
        capture=Capture(
            steps=(dark(), Step("nir"), Step("blue")),
            gain_mode="dark",
            gain_stages=(8, 9, 10, 11),
        )
    ),
    "afterglow": Profile(
        capture=Capture(steps=(dark(), Step("blue"), gated("blue"), gated("vis")))
    ),
    # Spec 1.0.0: ein dark je Einstellung, hier vor nir und vor blue/vis.
    "scatter_split": Profile(
        sample_interval_ms=5000,
        capture=Capture(
            steps=(
                dark(gap_ms=100),
                Step("nir", on_ms=110),
                dark(),
                Step("blue"),
                Step("vis"),
            )
        ),
    ),
}


@dataclass(frozen=True)
class PicoConfig:
    """Konfiguration eines simulierten Picos; ``info`` meldet sie bei jedem Boot."""

    name: str | None = None
    """``info.sys.device_name``; Standard ``pico-<Index>``."""
    fw: str = "0.3.0-sim"
    profiles: dict[str, Profile] = field(default_factory=lambda: dict(DEFAULT_PROFILES))
    """Profildatei des Picos: Name → Einstellungen."""
    default_profile: str = DEFAULT_PROFILE
    """Profil bei ``cmd start`` mit ``profile = null`` und bei Start am Gerät."""
    default_dur_s: int = 600
    """Dauer bei ``cmd start`` mit ``dur = null``."""
    tele_interval_s: float = 60.0
    alarm_interval_s: float = 5.0
    """Alarmprüfung außerhalb von Messreihen (Spec 0.5.0); in Messreihen je ``data``."""
    ntp_interval_s: float = 900.0
    first_sync_s: float | None = 2.0
    """Erste NTP-Synchronisation nach dem Boot; ``None`` = nie (``ts`` bleibt ``null``)."""
    drift_ppm: float | None = None
    """Gangabweichung des Quarzes; ``None`` = zufällig im Bereich ±20 ppm."""
    sensors: SensorConfig = field(default_factory=SensorConfig)
    alarms: tuple[Alarm, ...] = DEFAULT_ALARMS
    buf_cap: int = 256
    ssid: str = "thesis-lab"


@dataclass
class ActiveRun:
    truth: RunTruth
    profile: Profile
    start_t: float
    """Wahre Startzeit; Messzyklen liegen bei ``start_t + k · Intervall``."""

    @property
    def run_id(self) -> int:
        return self.truth.run


def device_id(seed: int, index: int) -> str:
    """Stabile Hardware-ID aus Seed und Index, 16 Hex-Zeichen."""
    return hashlib.sha256(f"picosim:{seed}:{index}".encode()).hexdigest()[:16]


class SimPico:
    def __init__(
        self,
        index: int,
        seed: int,
        config: PicoConfig,
        scheduler: Scheduler,
        bus: Bus,
        manifest: Manifest,
        flash: Flash | None = None,
        sd: SdSink | None = None,
    ) -> None:
        self.index = index
        self.sd = sd
        """SD-Karte; ``None``, wenn das Szenario keine schreibt."""
        self.dev = device_id(seed, index)
        self.config = config
        self.name = config.name or f"pico-{index}"
        self.scheduler = scheduler
        self.bus = bus
        self.flash = flash or Flash()
        self.rng = random.Random(f"picosim:{seed}:{index}")
        self.manifest = manifest
        self.truth = manifest.device(self.dev, self.name)
        # Eigener Zufall für Störungen, damit sie die Messwerte nicht verschieben.
        self.faults = FaultPlan(random.Random(f"picosim:{seed}:{index}:faults"))
        rom = "28" + hashlib.sha256(f"rom:{self.dev}".encode()).hexdigest()[:14]
        self.environment = Environment(phase=self.rng.uniform(0, 6.28))
        self.sensors = Sensors(config.sensors, self.environment, self.rng, rom)
        self.drift_ppm = (
            config.drift_ppm
            if config.drift_ppm is not None
            else self.rng.uniform(-20, 20)
        )

        self.powered = False
        self.boot: int = -1
        self.clock = PicoClock(boot_at=scheduler.now, drift_ppm=self.drift_ppm)
        self.run: ActiveRun | None = None
        self._link: PicoLink | None = None
        self._seq: dict[str, int] = {}
        self._alarm_raised: dict[str, bool] = {}
        self._generation = 0
        """Zählt Boots; geplante Aufgaben eines alten Boots verfallen."""
        self._offline = False
        """Verbindung zum Broker weg, Pico läuft weiter und puffert."""
        self._buffer: list[Outgoing] = []
        self._stale_run_after_reboot = 0
        self._stale_run: tuple[int, int] | None = None
        """``(run, Anzahl)``: so viele Datensätze tragen nach dem Neustart noch ``run``."""
        self._wrong_rom = 0
        self._double_ack = False

    @property
    def run_id(self) -> int | None:
        return self.run.run_id if self.run else None

    @property
    def online(self) -> bool:
        """Eingeschaltet und mit dem Broker verbunden (empfängt Befehle)."""
        return self.powered and not self._offline

    # Ein- und Ausschalten

    def power_on(self, reset_cause: str = "PWRON") -> None:
        if self.powered:
            return
        self._generation += 1
        self.powered = True
        self.boot = self.flash.take_boot()
        self.clock = PicoClock(boot_at=self.scheduler.now, drift_ppm=self.drift_ppm)
        self.truth.boots.append(BootTruth(self.boot, reset_cause, self.clock))
        self._seq = {}
        self._alarm_raised = {}
        if self._stale_run_after_reboot and self.truth.runs:
            self._stale_run = (self.truth.runs[-1].run, self._stale_run_after_reboot)
            self._stale_run_after_reboot = 0
        self._link = self.bus.pico_link(self.dev, self.on_command)
        self._link.connect()
        self._emit("info", self._info_body(reset_cause), run=None)
        self._log("info", "main", "boot complete", {"reset_cause": reset_cause})

        gen = self._generation
        self._every(1.0, self.config.tele_interval_s, gen, self._send_tele)
        self._every(
            self.config.alarm_interval_s,
            self.config.alarm_interval_s,
            gen,
            self._watch_alarms,
        )
        if self.config.first_sync_s is not None:
            self._every(
                self.config.first_sync_s, self.config.ntp_interval_s, gen, self._ntp_sync
            )

    def power_off(self) -> None:
        """Strom weg: keine Ende-Datensätze, der Broker meldet ``offline`` per Last Will."""
        if not self.powered:
            return
        if self.run is not None:
            self.run.truth.ended_at = self.scheduler.now
            self.run = None
        self.truth.boots[-1].power_off_at = self.scheduler.now
        self.powered = False
        self._generation += 1
        # Der Puffer liegt im RAM: Was nicht gesendet war, ist verloren.
        for out in self._buffer:
            self._lost(out, "buffer_lost")
        self._buffer = []
        self._offline = False
        if self._link is not None:
            self._link.power_off()
            self._link = None

    def reboot(self, delay_s: float = 2.0, reset_cause: str = "WDT") -> None:
        self.power_off()
        self.scheduler.after(delay_s, lambda: self.power_on(reset_cause))

    # Messreihen

    def start_run(
        self,
        dur: int | None,
        session: str | None = None,
        cmd_id: str | None = None,
        profile: str | None = None,
    ) -> int | None:
        """Startet eine Messreihe; ``None``, wenn schon eine läuft, der Pico aus ist
        oder er das Profil nicht kennt. ``profile = None``: Standardprofil."""
        name = self.config.default_profile if profile is None else profile
        if not self.powered or self.run is not None or name not in self.config.profiles:
            return None
        settings = self.config.profiles[name]
        truth = RunTruth(
            run=self.flash.take_run(),
            boot=self.boot,
            dur=dur,
            session=session,
            cmd_id=cmd_id,
            profile=name,
            started_at=self.scheduler.now,
        )
        self.truth.runs.append(truth)
        self.run = ActiveRun(truth, settings, start_t=self.scheduler.now)
        self._emit(
            "run",
            {
                "ev": "start",
                "dur": dur,
                "session": session,
                "cmd_id": cmd_id,
                "profile": name,
                "cfg": settings.cfg(),
            },
            run=truth.run,
        )
        self._log("info", "run", "run started", {"run": truth.run, "dur": dur})
        gen, run_id = self._generation, truth.run
        self.scheduler.at(self.scheduler.now, lambda: self._sample(gen, run_id))
        if dur is not None:
            self.scheduler.after(
                self.clock.sim_delay(dur),
                lambda: self._end_if_current(gen, run_id, "duration"),
            )
        return truth.run

    def end_run(self, reason: str, cmd_id: str | None = None) -> None:
        if self.run is None:
            return
        truth = self.run.truth
        truth.ended_at = self.scheduler.now
        truth.end_reason = reason
        self._emit(
            "run",
            {"ev": "end", "cmd_id": cmd_id, "reason": reason, "n_data": truth.n_data},
            run=truth.run,
        )
        self.run = None
        self._log("info", "run", "run ended", {"run": truth.run, "reason": reason})

    def _end_if_current(self, gen: int, run_id: int, reason: str) -> None:
        if gen == self._generation and self.run_id == run_id:
            self.end_run(reason)

    def _sample(self, gen: int, run_id: int) -> None:
        if gen != self._generation or self.run is None or self.run.run_id != run_id:
            return
        truth = self.run.truth
        seq = truth.n_data
        m = self.sensors.measure(self.scheduler.now, self.run.profile.capture)
        expect = OK
        if self._wrong_rom and m["ds18b20"] is not None:
            self._wrong_rom -= 1
            (value,) = m["ds18b20"].values()
            m["ds18b20"] = {self._other_rom(): value}
            self._fault("wrong_rom", f"run={run_id} seq={seq}")
            expect = faults.DS18B20_ROM_MISMATCH
        self._emit("data", {"m": m}, run=run_id, seq=seq, expect=expect)
        truth.n_data += 1
        self._check_alarms(m, seq)
        interval = self.clock.sim_delay(self.run.profile.sample_interval_ms / 1000)
        next_t = self.run.start_t + truth.n_data * interval
        self.scheduler.at(next_t, lambda: self._sample(gen, run_id))

    # Befehle

    def on_command(self, topic: str, payload: bytes) -> None:
        if not self.powered:
            return
        try:
            cmd = json.loads(payload)
            cmd_id, act = cmd["id"], cmd["act"]
        except ValueError, KeyError, TypeError:
            self._log("warn", "cmd", "invalid command", {"topic": topic})
            return
        if act == "start":
            if self.run is not None:
                self._ack(
                    cmd_id, "rejected", f"run {self.run.run_id} is active", self.run_id
                )
                return
            profile = cmd.get("profile")
            if profile is not None and profile not in self.config.profiles:
                self._ack(cmd_id, "rejected", f"unknown profile {profile}", self.run_id)
                return
            dur = cmd.get("dur")
            run_id = self.start_run(
                self.config.default_dur_s if dur is None else dur,
                cmd.get("session"),
                cmd_id,
                profile,
            )
            self._ack(cmd_id, "ok", None, run_id)
        elif act == "stop":
            target = cmd.get("run")
            if self.run is None or self.run.run_id != target:
                self._ack(cmd_id, "rejected", f"run {target} is not active", self.run_id)
                return
            self.end_run("manual", cmd_id)
            self._ack(cmd_id, "ok", None, target)
        else:
            self._ack(cmd_id, "error", f"unknown action {act!r}", self.run_id)

    def _ack(self, cmd_id: str, res: str, msg: str | None, run: int | None) -> None:
        body = {"cmd_id": cmd_id, "res": res, "msg": msg}
        self._emit("ack", body, run=run)
        if self._double_ack:
            self._double_ack = False
            self._fault("double_ack", f"cmd_id={cmd_id}")
            self._emit("ack", body, run=run, expect=faults.SECOND_ACK)

    # Störungen, die ein Szenario auslösen kann

    def fail_sensor(self, sensor: str, duration_s: float) -> None:
        """Sensor antwortet ``duration_s`` lang nicht: ``err``, Messwert ``null``."""
        self.sensors.failed.add(sensor)
        self._emit(
            "err",
            {
                "module": sensor,
                "reason": "sensor does not respond",
                "code": 1,
                "state": None,
            },
            run=self.run_id,
        )
        gen = self._generation

        def recover() -> None:
            self.sensors.failed.discard(sensor)
            if gen == self._generation:
                self._log("info", sensor, "sensor responds again")

        self.scheduler.after(duration_s, recover)

    def outage(self, duration_s: float, *, reverse: bool = False) -> None:
        """Verbindung zum Broker ``duration_s`` lang weg (WLAN): Der Broker meldet
        ``offline`` per Last Will, der Pico puffert (``buf.fill``, höchstens ``buf_cap``)
        und sendet danach nach, in Reihenfolge oder mit ``reverse`` rückwärts."""
        if not self.online or self._link is None:
            return
        self._offline = True
        self._link.drop_connection()
        order = "rückwärts" if reverse else "in Reihenfolge"
        self._fault("outage", f"{duration_s:g} s, Nachsenden {order}")
        gen = self._generation
        self.scheduler.after(duration_s, lambda: self._reconnect(gen, reverse=reverse))

    def _reconnect(self, gen: int, *, reverse: bool) -> None:
        if gen != self._generation or self._link is None:
            return
        self._link.restore_connection()
        self._offline = False
        pending, self._buffer = self._buffer, []
        for out in reversed(pending) if reverse else pending:
            self._send(out)

    def stale_run_after_reboot(self, count: int = 3) -> None:
        """Firmware-Fehler: Nach dem nächsten Neustart tragen die ersten ``count``
        Datensätze ohne Messreihe (``tele``, ``log``, ``err``) noch die ``run`` der
        letzten Messreihe aus dem alten Boot."""
        self._stale_run_after_reboot = count

    def wrong_rom(self, samples: int = 3) -> None:
        """Firmware-Fehler: Die nächsten ``samples`` Messzyklen melden den DS18B20 unter
        einer anderen ROM-ID als ``info``."""
        self._wrong_rom = samples

    def double_ack_next(self) -> None:
        """Firmware-Fehler: Der nächste Befehl wird zweimal bestätigt, mit neuer ``seq``."""
        self._double_ack = True

    def repeat_info(self) -> None:
        """Firmware-Fehler: ``info`` desselben Boots noch einmal, mit neuer ``seq``."""
        if not self.powered:
            return
        self._fault("repeat_info", f"boot={self.boot}")
        reset_cause = self.truth.boots[-1].reset_cause
        self._emit("info", self._info_body(reset_cause), run=None, expect=faults.CONFLICT)

    def inject(self, topic: str, payload: bytes, *, retain: bool, expect: Expect) -> None:
        """Nachricht, die die Firmware so nie erzeugt (z. B. unbekanntes Topic, falscher
        ``status``); erscheint nur in ``sent``, nicht in ``generated``."""
        if self._link is None:
            return
        self._fault("inject", topic)
        self._send(Outgoing(topic, payload, retain, expect, original=False))

    # Periodische Aufgaben

    def _every(
        self, first: float, interval: float, gen: int, task: Callable[[], None]
    ) -> None:
        def tick() -> None:
            if gen != self._generation:
                return
            task()
            self.scheduler.after(self.clock.sim_delay(interval), tick)

        self.scheduler.after(self.clock.sim_delay(first), tick)

    def _ntp_sync(self) -> None:
        sync = self.clock.sync(self.scheduler.now, self.rng)
        self._log("info", "ntp", "time synchronized", {"corr": sync.corr})

    def _send_tele(self) -> None:
        stats = self._link.stats if self._link else None
        last = self.clock.syncs[-1] if self.clock.syncs else None
        air = self.environment.temperature(self.scheduler.now)
        body = {
            "sys": {
                "mem_free": int(self.rng.gauss(180_000, 2_000)),
                "cpu_temp": round(air + 6.0 + self.rng.gauss(0, 0.3), 1),
                "vsys": round(self.rng.gauss(5.0, 0.02), 2),
            },
            "wlan": {"rssi": round(self.rng.gauss(-58, 2)), "ssid": self.config.ssid},
            "mqtt": {
                "state": stats.state if stats else "DISCONNECTED",
                "reconnects": stats.reconnects if stats else 0,
                "pub_ok": stats.pub_ok if stats else 0,
                "pub_fail": stats.pub_fail if stats else 0,
            },
            "sd": {"state": "CONNECTED" if self.sd is not None else "DISCONNECTED"},
            "buf": {"fill": len(self._buffer), "cap": self.config.buf_cap},
            "ntp": {"last_up": last.up, "last_corr": last.corr} if last else None,
        }
        self._emit("tele", body, run=self.run_id)

    # Alarme

    def _watch_alarms(self) -> None:
        """Außerhalb von Messreihen: Alarme ohne Datensatz, ``ref_seq = null``."""
        if self.run is None:
            self._check_alarms({"dht22": self.sensors.dht22(self.scheduler.now)}, None)

    def _check_alarms(self, m: dict[str, Any], seq: int | None) -> None:
        """``seq`` des auslösenden ``data``-Datensatzes; ``None`` außerhalb von Messreihen."""
        dht = m.get("dht22")
        if not dht:
            return
        for alarm in self.config.alarms:
            value = dht.get(alarm.quantity)
            if value is None:
                continue
            raised = self._alarm_raised.get(alarm.id, False)
            sign = 1 if alarm.above else -1
            if not raised and sign * (value - alarm.threshold) > 0:
                state = "raised"
            elif raised and sign * (value - alarm.threshold) < -alarm.hysteresis:
                state = "cleared"
            else:
                continue
            self._alarm_raised[alarm.id] = state == "raised"
            body = {
                "id": alarm.id,
                "state": state,
                "src": "dht22",
                "val": value,
                "thr": alarm.threshold,
                "sev": alarm.sev,
                "ref_seq": seq,
            }
            self._emit("alert", body, run=self.run_id, alarm_id=alarm.id)

    # Datensätze

    def _log(
        self, lvl: str, module: str, msg: str, ctx: dict[str, Any] | None = None
    ) -> None:
        self._emit(
            "log", {"lvl": lvl, "module": module, "msg": msg, "ctx": ctx}, run=self.run_id
        )

    def _emit(
        self,
        k: str,
        body: dict[str, Any],
        *,
        run: int | None,
        seq: int | None = None,
        alarm_id: str | None = None,
        expect: Expect = OK,
    ) -> None:
        if self._link is None:
            return
        if seq is None:
            seq = self._seq.get(k, 0)
            self._seq[k] = seq + 1
        if run is None and self._stale_run is not None and k in {"tele", "log", "err"}:
            run, left = self._stale_run
            self._stale_run = (run, left - 1) if left > 1 else None
            self._fault("stale_run", f"k={k} seq={seq} run={run} boot={self.boot}")
            expect = faults.RUN_BOOT_MISMATCH
        up = self.clock.up(self.scheduler.now)
        record = {
            "v": SCHEMA_VERSION,
            "k": k,
            "dev": self.dev,
            "fw": self.config.fw,
            "boot": self.boot,
            "run": run,
            "seq": seq,
            "up": up,
            "ts": self.clock.ts(up),
            **body,
        }
        payload = faults.encode(record)
        topic = topics.topic(k, self.dev, alarm_id)
        retain = k in topics.RETAINED
        now = self.scheduler.now
        self.bus.generated.append(
            Sent(now, self.dev, topic, payload, retain, expect=expect)
        )
        # Auf die Karte kommt der Datensatz vor den MQTT-Störungen (plan-simulator.md §4).
        if self.sd is not None:
            self.sd.write(self.dev, self.boot, run, payload, expect)
        outgoing, applied = self.faults.apply(
            record, Outgoing(topic, payload, retain, expect)
        )
        for a in applied:
            self._fault(a.name, f"k={k} seq={seq} run={run}")
        if not any(out.original for out in outgoing):
            self.manifest.lost.append(
                Sent(now, self.dev, topic, payload, retain, expect=expect)
            )
        for out in outgoing:
            self._send(out)

    def _send(self, out: Outgoing) -> None:
        if self._link is None:
            return
        if self._offline:
            if len(self._buffer) >= self.config.buf_cap:
                self._lost(out, "buffer_overflow")
            else:
                self._buffer.append(out)
            return
        self._link.publish(out.topic, out.payload, retain=out.retain, expect=out.expect)

    def _lost(self, out: Outgoing, reason: str) -> None:
        now = self.scheduler.now
        self.manifest.lost.append(
            Sent(now, self.dev, out.topic, out.payload, out.retain, expect=out.expect)
        )
        self._fault(reason, out.topic)

    def _fault(self, fault: str, detail: str) -> None:
        self.manifest.fault(self.scheduler.now, self.dev, fault, detail)

    def _other_rom(self) -> str:
        return "28" + hashlib.sha256(f"other-rom:{self.dev}".encode()).hexdigest()[:14]

    def _info_body(self, reset_cause: str) -> dict[str, Any]:
        cfg = self.config.sensors
        return {
            "sys": {
                "device_name": self.name,
                "reset_cause": reset_cause,
            },
            "sensors": {
                "ds18b20": cfg.ds18b20,
                "dht22": cfg.dht22,
                "tcs3448": cfg.tcs3448,
            },
            "ds18b20": {
                "resolution_bits": cfg.ds18b20_resolution_bits,
                "rom": self.sensors.rom if cfg.ds18b20 else None,
            },
            # agc: regelt die aktive Messreihe den Gain (Spec 0.5.0); info kommt beim Boot.
            "tcs3448": {
                "smux_mode": cfg.smux_mode,
                "agc": self.run is not None and self.run.profile.capture.regulated,
            },
            "leds": [
                {"id": led, "peak_nm": LED_PEAK_NM[led], "pin": 16 + i}
                for i, led in enumerate(LED_IDS)
            ],
            "profiles": {
                "names": list(self.config.profiles),
                "default": self.config.default_profile,
            },
            "pio": {"hz": 125_000_000, "prog": "1"},
            "pwm": {"hz": 20_000, "sync": True},
            "sd": None,
        }
