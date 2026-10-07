"""Gerätezeit (plan-processor.md 5.2): ts gesetzt → synced, sonst Anker + up."""

from datetime import UTC, datetime, timedelta

from pipeline.processing.timebase import anchor, device_time, unix_seconds, uptime_ms

RECEIVED = datetime(2026, 10, 6, 12, 0, 0, 250_000, tzinfo=UTC)


def test_synced():
    t = device_time(1_790_812_800, 12.345, RECEIVED)
    assert t.ts_device == t.ts_device_reported == datetime(2026, 10, 1, tzinfo=UTC)
    assert (t.ts_quality, t.uptime_ms) == ("synced", 12_345)


def test_geschaetzt_aus_dem_anker():
    ts_anchor = anchor(RECEIVED, 100.5)
    assert ts_anchor == RECEIVED - timedelta(seconds=100.5)
    t = device_time(None, 160.5, ts_anchor)
    assert t.ts_device == RECEIVED + timedelta(seconds=60)
    assert (t.ts_device_reported, t.ts_quality, t.uptime_ms) == (
        None,
        "estimated",
        160_500,
    )


def test_anker_macht_kopien_gleich():
    """Zwei Kopien desselben Datensatzes ergeben dieselbe Zeit, auch wenn sie zu
    verschiedenen Zeiten empfangen werden: Es zählt nur der Anker des Boots."""
    ts_anchor = anchor(RECEIVED, 10.0)
    first = device_time(None, 42.001, ts_anchor)
    again = device_time(None, 42.001, ts_anchor)
    assert first == again


def test_millisekunden_ohne_rundungsfehler():
    assert uptime_ms(0.001) == 1
    assert uptime_ms(1234.567) == 1_234_567
    assert uptime_ms(0.1 + 0.2) == 300


def test_laptop_zeit():
    assert unix_seconds(1.5) == datetime(1970, 1, 1, 0, 0, 1, 500_000, tzinfo=UTC)
