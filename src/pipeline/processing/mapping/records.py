"""Pico-Datensätze, die nur Zeilen schreiben: ``data``, ``tele``, ``alert``, ``err``,
``log``, ``ack``, dazu ``status`` (docs/plan-processor.md 5.3)."""

from typing import Any

from datenspec.models import (
    AckRecord,
    AlertRecord,
    DataRecord,
    ErrRecord,
    LogRecord,
    TcsCapture,
    TeleRecord,
)

from pipeline.processing.mapping.common import Tx, head, pico_header
from pipeline.processing.state import Effects
from pipeline.processing.timebase import uptime_ms

TCS_CHANNELS = (
    "f1",
    "f2",
    "f3",
    "f4",
    "f5",
    "f6",
    "f7",
    "f8",
    "fz",
    "fy",
    "fxl",
    "nir",
    "vis",
)


def map_data(tx: Tx, record: DataRecord) -> Effects:
    header = pico_header(tx, record)
    if isinstance(header, Effects):
        return header
    boot, time = header
    m = record.measurements
    ds18b20 = None
    if m.ds18b20 is not None:
        ((rom, ds18b20),) = m.ds18b20.items()
        expected = boot.ds18b20_rom
        if expected is not None and rom != expected:
            return tx.fail(
                "ds18b20_rom_mismatch",
                f"DS18B20 {rom} im Datensatz, {expected} laut info von Boot {record.boot}",
            )
    columns = head(tx, record, time)
    tx.add_row(
        "measurements",
        {
            **columns,
            "dht22_t_c": m.dht22.temperature if m.dht22 else None,
            "dht22_rh": m.dht22.relative_humidity if m.dht22 else None,
            "ds18b20_t_c": ds18b20,
        },
    )
    for index, capture in enumerate(m.tcs3448 or ()):
        tx.add_row("tcs_captures", {**columns, **_capture(index, capture)})
    return tx.done()


def _capture(index: int, c: TcsCapture) -> dict[str, Any]:
    return {
        "capture_idx": index,
        "ill": c.illumination,
        "gated": c.gated,
        "led_nir": c.led.nir,
        "led_blue": c.led.blue,
        "led_vis": c.led.vis,
        "dt_ms": c.dt,
        "gain": c.gain,
        "atime": c.atime,
        "astep": c.astep,
        **{channel: getattr(c.raw, channel) for channel in TCS_CHANNELS},
        "vis_2": c.raw.vis_2,
        "vis_3": c.raw.vis_3,
        "sat": c.saturated,
        "lux": c.lux,
        "cct": c.cct,
        "cie_x": c.cie_x,
        "cie_y": c.cie_y,
    }


def map_tele(tx: Tx, record: TeleRecord) -> Effects:
    header = pico_header(tx, record)
    if isinstance(header, Effects):
        return header
    _boot, time = header
    tx.add_row(
        "telemetry",
        {
            **head(tx, record, time),
            "mem_free_b": record.sys.mem_free,
            "cpu_temp_c": record.sys.cpu_temp,
            "vsys_v": record.sys.vsys,
            "wlan_rssi_dbm": record.wlan.rssi if record.wlan else None,
            "wlan_ssid": record.wlan.ssid if record.wlan else None,
            "mqtt_state": record.mqtt.state,
            "mqtt_reconnects": record.mqtt.reconnects,
            "mqtt_pub_ok": record.mqtt.pub_ok,
            "mqtt_pub_fail": record.mqtt.pub_fail,
            "sd_state": record.sd.state,
            "buf_fill": record.buf.fill,
            "buf_cap": record.buf.cap,
            "ntp_last_up_ms": uptime_ms(record.ntp.last_up) if record.ntp else None,
            "ntp_last_corr_ms": record.ntp.last_corr * 1000 if record.ntp else None,
        },
    )
    return tx.done()


def map_event(tx: Tx, record: AlertRecord | ErrRecord | LogRecord | AckRecord) -> Effects:
    header = pico_header(tx, record)
    if isinstance(header, Effects):
        return header
    _boot, time = header
    columns = head(tx, record, time)
    match record:
        case AlertRecord():
            table, values = (
                "alerts",
                {
                    "alert_id": record.id,
                    "state": record.state,
                    "src": record.source,
                    "val": record.value,
                    "thr": record.threshold,
                    "sev": record.severity,
                    "ref_seq": record.ref_seq,
                },
            )
        case ErrRecord():
            table, values = (
                "errors",
                {
                    "module": record.module,
                    "reason": record.reason,
                    "code": record.code,
                    "module_state": record.state,
                },
            )
        case LogRecord():
            table, values = (
                "logs",
                {
                    "level": record.level,
                    "module": record.module,
                    "message": record.msg,
                    "context": record.ctx,
                },
            )
        case AckRecord():
            table, values = (
                "command_acks",
                {
                    "cmd_id": record.cmd_id,
                    "result": record.result,
                    "message": record.msg,
                },
            )
    tx.add_row(table, {**columns, **values})
    return tx.done()


def map_status(tx: Tx) -> Effects:
    """``status`` (Klartext, Last Will): Gerät aus dem Topic, Zeile in ``device_status``."""
    device_id = tx.row.device_id
    if device_id is None:  # schließt parse aus (topic_dev)
        return tx.fail("topic_dev", "status ohne Gerät im Topic")
    tx.ensure_device(device_id)
    tx.add_row(
        "device_status",
        {
            "device_id": device_id,
            "status": tx.parsed.status,
            "ts_received": tx.row.ts_received,
            "mqtt_retained": bool(tx.row.mqtt_retained),
        },
    )
    return tx.done()
