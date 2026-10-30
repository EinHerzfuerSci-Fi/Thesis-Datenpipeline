"""Datensätze, die Metadaten füllen: ``info`` (``boots``) und ``run`` (``runs``,
``run_captures``, ``run_events``), docs/plan-processor.md 5.3.

Die zuerst verarbeitete Quelle füllt die Zeile; die andere Quelle bekommt ``superseded``
(ADR 0003, C1). Eine zweite Nachricht derselben Quelle mit anderer ``seq`` ist
``conflict`` mit ``duplicate_of`` auf die füllende Nachricht (O5).
"""

from dataclasses import replace
from typing import Any

from datenspec.models import CaptureStep, InfoRecord, RunEndRecord, RunStartRecord

from pipeline.processing.keys import BootRef, RunRef
from pipeline.processing.mapping.common import (
    Tx,
    ensure_boot,
    head,
    pico_header,
    run_boot_mismatch,
)
from pipeline.processing.state import BootState, Effects, FirstOf, RunState
from pipeline.processing.timebase import anchor, device_time

LED_IDS = ("nir", "blue", "vis")


def map_info(tx: Tx, record: InfoRecord) -> Effects:
    tx.ensure_device(record.device_id)
    ref = BootRef(record.device_id, record.boot)
    boot = tx.boot(ref)
    if boot is not None and not boot.is_placeholder:
        if boot.info_source != tx.row.source:
            return tx.only("superseded")
        first = FirstOf(record.device_id, record.boot, "info", tx.row.source)
        return tx.only("conflict", duplicate_of=boot.info_raw_id, first_of=first)
    ts_anchor = boot.ts_anchor if boot else anchor(tx.row.ts_received, record.uptime)
    time = device_time(record.timestamp, record.uptime, ts_anchor)
    if record.run is not None:  # laut Spec null; sonst wie bei allen Datensätzen
        header = pico_header(tx, record)
        if isinstance(header, Effects):
            return header
    columns = _info_columns(record)
    columns |= {
        key: value
        for key, value in head(tx, record, time).items()
        if key in {"ts_device", "ts_device_reported", "ts_quality", "uptime_ms"}
    }
    columns |= {"ts_received": tx.row.ts_received, "source": tx.row.source}
    base = boot or BootState(record.device_id, record.boot, tx.row.ts_received, ts_anchor)
    tx.put_boot(replace(base, is_placeholder=False, info=columns, info_raw_id=tx.row.id))
    return tx.done()


def _info_columns(r: InfoRecord) -> dict[str, Any]:
    leds = {led.id: led for led in r.leds}
    columns: dict[str, Any] = {
        "fw": r.firmware,
        "device_name": r.sys.device_name,
        "reset_cause": r.sys.reset_cause,
        "has_ds18b20": r.sensors.ds18b20,
        "has_dht22": r.sensors.dht22,
        "has_tcs3448": r.sensors.tcs3448,
        "ds18b20_rom": r.ds18b20.rom,
        "ds18b20_resolution_bits": r.ds18b20.resolution_bits,
        "tcs_smux_mode": r.tcs3448.smux_mode,
        "tcs_agc": r.tcs3448.automatic_gain_control,
        "pio_hz": r.pio.hz,
        "pio_prog": r.pio.prog,
        "pwm_hz": r.pwm.hz,
        "pwm_sync": r.pwm.sync,
        "sd_total_b": r.sd.total if r.sd else None,
        "sd_free_b": r.sd.free if r.sd else None,
    }
    for led_id in LED_IDS:
        led = leds.get(led_id)
        columns[f"led_{led_id}_peak_nm"] = led.peak_nm if led else None
        columns[f"led_{led_id}_pin"] = led.pin if led else None
    return columns


def map_run(tx: Tx, record: RunStartRecord | RunEndRecord) -> Effects:
    tx.ensure_device(record.device_id)
    boot = ensure_boot(tx, record)
    time = device_time(record.timestamp, record.uptime, boot.ts_anchor)
    run = tx.run(RunRef(record.device_id, record.run))
    if run is not None and run.boot_id != record.boot:
        return run_boot_mismatch(tx, run, record.boot)
    if isinstance(record, RunStartRecord):
        return _start(tx, record, run, time)
    return _end(tx, record, run, time)


def _start(tx: Tx, record: RunStartRecord, run: RunState | None, time: Any) -> Effects:
    if run is not None and run.start is not None:
        return _second(
            tx, record, run.start_source, run.start_raw_id, run.start["seq_start"]
        )
    gain = record.cfg.capture.gain_control
    start = {
        "session_id": record.session,
        "planned_duration_s": record.duration,
        "start_cmd_id": record.cmd_id,
        "ts_start": time.ts_device,
        "ts_quality_start": time.ts_quality,
        "uptime_start_ms": time.uptime_ms,
        "seq_start": record.seq,
        "profile": record.profile,
        "sample_interval_ms": record.cfg.sample_interval_ms,
        "gain_mode": gain.mode,
        "gain_stages": None if gain.stages is None else list(gain.stages),
    }
    tx.ensure_session(record.session)
    # Ein Start füllt die Messreihe genau einmal (sonst _second), also auch ihre Schritte.
    for index, step in enumerate(record.cfg.capture.captures):
        tx.add_row("run_captures", _capture_step(record, index, step))
    source, raw_id = tx.row.source, tx.row.id
    if run is None:
        new = RunState(
            record.device_id,
            record.run,
            record.boot,
            tx.row.ts_received,
            is_placeholder=False,
            start=start,
            start_source=source,
            start_raw_id=raw_id,
        )
        tx.put_run(new)
        tx.add_event(new, None, "run_start", record.cmd_id)
    else:
        # Platzhalter füllen: running → running bzw. finished → finished (P14).
        new = replace(
            run,
            is_placeholder=False,
            start=start,
            start_source=source,
            start_raw_id=raw_id,
        )
        tx.put_run(new)
        tx.add_event(new, run.state, "run_start", record.cmd_id)
    return tx.done()


def _capture_step(
    record: RunStartRecord, index: int, step: CaptureStep
) -> dict[str, Any]:
    return {
        "device_id": record.device_id,
        "run_id": record.run,
        "capture_idx": index,
        "ill": step.illumination,
        "gap_ms": step.gap_ms,
        "settle_ms": step.settle_ms,
        "delay_ms": step.delay_ms,
        "on_ms": step.on_ms,
    }


def _end(tx: Tx, record: RunEndRecord, run: RunState | None, time: Any) -> Effects:
    if run is not None and run.end is not None:
        return _second(tx, record, run.end_source, run.end_raw_id, run.end["seq_end"])
    end = {
        "stop_cmd_id": record.cmd_id,
        "ts_end": time.ts_device,
        "ts_quality_end": time.ts_quality,
        "uptime_end_ms": time.uptime_ms,
        "seq_end": record.seq,
        "n_data": record.n_data,
        "end_reason": record.reason,
    }
    base = run or RunState(record.device_id, record.run, record.boot, tx.row.ts_received)
    new = replace(
        base,
        state="finished",
        end=end,
        end_source=tx.row.source,
        end_raw_id=tx.row.id,
    )
    tx.put_run(new)
    # Auch ein neuer Platzhalter gilt bis zum Ende als laufend (kein eigenes Ereignis).
    tx.add_event(new, "running", "run_end", record.cmd_id)
    return tx.done()


def _second(
    tx: Tx,
    record: RunStartRecord | RunEndRecord,
    filled_by: str | None,
    raw_id: int | None,
    seq: int,
) -> Effects:
    """Start bzw. Ende ist schon gefüllt: andere Quelle ``superseded``, dieselbe Quelle
    (mit anderer ``seq``) ``conflict`` (O5)."""
    if filled_by != tx.row.source:
        return tx.only("superseded")
    first = FirstOf(record.device_id, record.boot, "run", tx.row.source, seq)
    return tx.only("conflict", duplicate_of=raw_id, first_of=first)
