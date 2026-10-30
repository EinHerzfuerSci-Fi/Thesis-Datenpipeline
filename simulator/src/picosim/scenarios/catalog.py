"""Szenario-Katalog. Zeiten in Sekunden ab Szenariobeginn."""

from typing import TYPE_CHECKING, Any

from picosim import topics
from picosim.device import DEFAULT_PROFILE, PicoConfig, Profile
from picosim.faults import IGNORED, STATUS_VALUE
from picosim.scenarios import scenario

if TYPE_CHECKING:
    from picosim.world import World


# Geräte, die im Szenario nie senden: fremdes dev im Payload, Notiz zu unbekanntem Pico.
OTHER_DEV = "0123456789abcdef"
UNKNOWN_DEV = "00000000deadbeef"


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
    """Start mit Standarddauer (dur = null) und Profil fast_nir, Stopp per Befehl nach 15 s."""
    w.at(5, lambda: w.laptop.start(w.picos[0].dev, profile="fast_nir"))
    w.at(20, lambda: w.laptop.stop(w.picos[0].dev, _run_of(w, 0)))


@scenario("gain_regulation", duration_s=30)
def gain_regulation(w: World) -> None:
    """Start mit Profil agc_dark: Gain je Aufnahme aus den Stufen geregelt (Spec 0.5.0)."""
    w.at(5, lambda: w.laptop.start(w.picos[0].dev, dur=20, profile="agc_dark"))


@scenario("gated_capture", duration_s=30)
def gated_capture(w: World) -> None:
    """Start mit Profil afterglow: beleuchtete und gated Aufnahmen mit eigenem Timing je
    Schritt (Spec 0.6.0)."""
    w.at(5, lambda: w.laptop.start(w.picos[0].dev, dur=20, profile="afterglow"))


@scenario("scatter_split", duration_s=40)
def scatter_split(w: World) -> None:
    """Start mit Profil scatter_split: zwei dark-Aufnahmen je Zyklus (Spec 1.0.0)."""
    w.at(5, lambda: w.laptop.start(w.picos[0].dev, dur=30, profile="scatter_split"))


@scenario("command_rejections", duration_s=45)
def command_rejections(w: World) -> None:
    """Start mit unbekanntem Profil, Start während einer laufenden Messreihe und Stopp mit
    falscher run: alle rejected."""
    dev = w.picos[0].dev
    w.at(3, lambda: w.laptop.start(dev, dur=30, profile="gibt_es_nicht"))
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


@scenario("alerts_and_errors", duration_s=200)
def alerts_and_errors(w: World) -> None:
    """Temperatur über der Schwelle (alert raised/cleared), Ausfälle von DS18B20 und DHT22,
    einmal der DS18B20-Einschaltwert 85,0 °C; nach der Messreihe noch ein Alarm ohne
    Messreihe (run und ref_seq null)."""
    pico = w.picos[0]

    def set_temperature(value: float) -> None:
        pico.environment.base_t = value

    w.at(5, lambda: w.laptop.start(pico.dev, dur=160))
    w.at(30, lambda: set_temperature(31.5))
    w.at(45, lambda: setattr(pico.sensors, "power_on_reading", True))
    w.at(60, lambda: pico.fail_sensor("ds18b20", 20))
    w.at(90, lambda: set_temperature(22.0))
    w.at(120, lambda: pico.fail_sensor("dht22", 10))
    w.at(172, lambda: set_temperature(31.5))
    w.at(186, lambda: set_temperature(22.0))


@scenario(
    "soak_1h",
    duration_s=3600,
    devices=[
        PicoConfig(profiles={DEFAULT_PROFILE: Profile(sample_interval_ms=100)})
        for _ in range(3)
    ],
)
def soak_1h(w: World) -> None:
    """3 Picos mit 10 Hz eine Stunde lang; gedacht für --pace instant."""
    w.at(5, lambda: w.laptop.start(dur=3500))


# Störungen (plan-simulator.md §6, Schritt 3). Erwartete Ergebnisse stehen je Nachricht im
# Manifest (Sent.expect); verlorene Nachrichten in Manifest.lost.


@scenario(
    "mqtt_outage",
    duration_s=120,
    devices=[PicoConfig(tele_interval_s=10.0) for _ in range(3)],
)
def mqtt_outage(w: World) -> None:
    """Verbindungsabbrüche mit Puffer (Nachsenden in Reihenfolge und rückwärts, Ende vor
    Start), verlorene Nachrichten (einzeln, Bereich, Rate), verlorener Start und Ende."""
    steady, reversed_, lossy = w.picos
    # Pico 0: Verluste und ein Abbruch mitten in der Messreihe, Nachsenden in Reihenfolge.
    steady.faults.drop("data", seq=3).drop("data", seq=range(10, 14), times=None)
    steady.faults.drop("data", seq=range(20, 60), rate=0.1, times=None)
    w.at(5, lambda: w.laptop.start(steady.dev, dur=60))
    w.at(25, lambda: steady.outage(15))
    # Pico 1: Messreihe ganz im Abbruch, Nachsenden rückwärts: Ende vor Daten vor Start.
    w.at(3, lambda: reversed_.outage(47, reverse=True))
    w.at(6, lambda: reversed_.start_run(dur=20))
    # Pico 2: Start der ersten Messreihe verloren (Platzhalter), Ende der zweiten verloren
    # (bleibt laufend, nach dem Neustart aborted).
    lossy.faults.drop("run", ev="start")
    w.at(5, lambda: w.laptop.start(lossy.dev, dur=15))
    w.at(25, lambda: lossy.faults.drop("run", ev="end"))
    w.at(30, lambda: w.laptop.start(lossy.dev, dur=20))
    w.at(60, lambda: lossy.reboot(delay_s=2.0, reset_cause="WDT"))


@scenario("duplicates_and_conflicts", duration_s=60)
def duplicates_and_conflicts(w: World) -> None:
    """QoS-1-Wiederholungen (data, tele, info, Laptop) und Konflikte (gleicher Schlüssel,
    anderer Inhalt) bei data, log und tag."""
    pico = w.picos[0]

    def warmer(record: dict[str, Any]) -> None:
        record["m"]["dht22"]["t"] = round(record["m"]["dht22"]["t"] + 1.0, 2)

    def other_msg(record: dict[str, Any]) -> None:
        record["msg"] = "time synchronized (zweite Fassung)"

    pico.faults.duplicate("info").duplicate("tele", seq=0).duplicate("data", seq=5)
    pico.faults.conflict("data", warmer, seq=10).conflict("log", other_msg, seq=1)
    state: dict[str, str] = {}

    def session() -> None:
        state["session"] = w.laptop.session("Duplikate", variety="functional")

    w.at(2, session)
    w.at(2.5, w.laptop.resend_last)
    w.at(5, lambda: w.laptop.start(pico.dev, dur=40, session=state["session"]))
    w.at(10, lambda: w.laptop.tag(pico.dev, _run_of(w, 0), "setup", "a"))
    w.at(11, lambda: w.laptop.resend_last_changed(value="b"))
    w.at(20, lambda: w.laptop.annotate("Deckel offen", dev=pico.dev))
    w.at(21, w.laptop.resend_last)


@scenario("garbage", duration_s=40)
def garbage(w: World) -> None:
    """Kaputtes JSON, Schemaverletzung, falsches dev im Payload, Datensatz auf falschem
    Topic, unbekanntes Topic, falscher status. Unbekanntes Topic und falscher status kommen
    nur bei MQTT_AUTH=off an (ADR 0007: ein Pico schreibt nur seine Topics)."""
    pico = w.picos[0]

    def humid(record: dict[str, Any]) -> None:
        record["m"]["dht22"]["rh"] = 55

    pico.faults.corrupt_json("data", seq=2).violate_schema("data", humid, seq=4)
    pico.faults.wrong_dev("tele", OTHER_DEV, seq=0).wrong_topic("log", "tele", seq=3)
    w.at(3, lambda: w.laptop.start(pico.dev, dur=25))
    w.at(
        10,
        lambda: pico.inject(
            f"thesis/{pico.dev}/debug", b'{"hello":1}', retain=False, expect=IGNORED
        ),
    )
    w.at(
        12,
        lambda: pico.inject(
            topics.topic("status", pico.dev),
            b"restarting",
            retain=True,
            expect=STATUS_VALUE,
        ),
    )


@scenario("mapping_rules", duration_s=100)
def mapping_rules(w: World) -> None:
    """Regeln des processor: Start mit unbekannter Session, falsche DS18B20-ROM, Alarm auf
    fremdem Sub-Topic, Ende vor dem Start (up), zweites Ack, zweite info, run aus dem alten
    Boot nach einem Neustart, Notiz zu einem unbekannten Pico."""
    pico = w.picos[0]
    pico.faults.wrong_alarm_topic("temp_low").end_before_start()

    def set_temperature(value: float) -> None:
        pico.environment.base_t = value

    def start_second() -> None:
        pico.double_ack_next()
        w.laptop.start(pico.dev, dur=10)

    def reboot_with_stale_run() -> None:
        pico.stale_run_after_reboot(3)
        pico.reboot(delay_s=2.0, reset_cause="WDT")

    w.at(3, lambda: w.laptop.start(pico.dev, dur=15, session=w.laptop.new_id()))
    w.at(6, lambda: pico.wrong_rom(2))
    w.at(8, lambda: set_temperature(31.5))
    w.at(13, lambda: set_temperature(22.0))
    w.at(25, start_second)
    w.at(40, pico.repeat_info)
    w.at(45, lambda: w.laptop.start(pico.dev, dur=40))
    w.at(55, reboot_with_stale_run)
    w.at(70, lambda: w.laptop.annotate("Notiz zu fremdem Pico", dev=UNKNOWN_DEV))


# SD-Karte (ADR 0012, F; plan-simulator.md §6, Zeilen mit Weg SD). Ohne sd_dir laufen die
# Szenarien nur über MQTT; die SD-Störungen greifen dann nicht.


@scenario("lost_end_then_sd", duration_s=80)
def lost_end_then_sd(w: World) -> None:
    """Start der ersten und Ende der zweiten Messreihe gehen per MQTT verloren, liegen aber
    auf der SD-Karte: Platzhalter bzw. overdue, nach dem SD-Import vollständig."""
    pico = w.picos[0]
    pico.faults.drop("run", ev="start", run=0).drop("run", ev="end", run=1)
    w.at(5, lambda: w.laptop.start(pico.dev, dur=20))
    w.at(35, lambda: w.laptop.start(pico.dev, dur=20))


@scenario("sd_power_loss", duration_s=90, devices=2)
def sd_power_loss(w: World) -> None:
    """Stromausfall beim Schreiben: abgeschnittene letzte Zeile und NUL-Block (Pico 0, nach
    einem Neustart mitten in der Messreihe); eine frühere, kürzere Kopie der Karte und
    eine Zeile mit ungültigem UTF-8 (Pico 1)."""
    first, second = w.picos
    w.at(5, lambda: w.laptop.start(first.dev, dur=40))
    w.at(25, lambda: first.reboot(delay_s=3.0, reset_cause="PWRON"))
    w.at(40, lambda: w.laptop.start(first.dev, dur=20))
    w.at(5, lambda: w.laptop.start(second.dev, dur=30))
    if w.sd is not None:
        sd = w.sd
        # Boot 0 von Pico 0: Strom weg mitten im Schreiben, Sektor danach genullt.
        w.at(24, lambda: sd.truncate_last_line(first.dev))
        w.at(24, lambda: sd.nul_tail(first.dev, after_newline=True))
        # Pico 1: Karte früh einmal kopiert (erste 30 Zeilen), dazu eine kaputte Zeile
        # mitten in der Datei (am Ende hieße sie „abgeschnitten“, Import incomplete).
        w.at(88, lambda: sd.earlier_copy(second.dev, 30))
        w.at(20, lambda: sd.garbage_line(second.dev))
        # Boot 1 von Pico 0: NUL-Block ohne Zeilenumbruch, hängt an der letzten Zeile.
        w.at(88, lambda: sd.nul_tail(first.dev, size=16, after_newline=False))
