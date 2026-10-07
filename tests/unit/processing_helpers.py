"""Hilfen für die Unit-Tests des processor: Nachrichten aus picosim als ``RawRow``."""

from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from functools import cache

from picosim.bus import Sent
from picosim.manifest import Manifest
from picosim.scenarios import SCENARIOS
from picosim.world import run_scenario
from pipeline.common.decode import decode_payload
from pipeline.common.topics import classify
from pipeline.processing.core import process_batch
from pipeline.processing.dedup import FIRST_COPY_RESULTS, Wanted
from pipeline.processing.keys import BootKey, DataKey, RecordKey, UuidKey
from pipeline.processing.mapping import map_message
from pipeline.processing.parse import parse
from pipeline.processing.rows import Outcome, RawRow
from pipeline.processing.state import Cache, Effects, FirstOf, Overlay

# Fester Start wie in den Tests des Simulators: 2026-10-01 00:00:00 UTC.
START = 1_790_812_800.0
DEV = "e6614103e7a1b2c3"
TS = datetime(2026, 10, 6, 12, 0, tzinfo=UTC)


@cache
def scenario(name: str) -> Manifest:
    return run_scenario(SCENARIOS[name], seed=0, start=START)


def mqtt_row(s: Sent, raw_id: int) -> RawRow:
    """Wie der Ingestor die Nachricht in ``raw_messages`` ablegt."""
    decoded = decode_payload(s.payload)
    return RawRow(
        id=raw_id,
        ts_received=datetime.fromtimestamp(s.t, UTC) + timedelta(milliseconds=50),
        source="mqtt",
        payload=decoded.text,
        topic=s.topic,
        device_id=classify(s.topic).sender_device_id,
        mqtt_dup=False,
        mqtt_retained=s.retain,
        decode_note=decoded.note,
    )


def rows(manifest: Manifest) -> Iterator[tuple[Sent, RawRow]]:
    for i, s in enumerate(manifest.sent, start=1):
        yield s, mqtt_row(s, i)


def row(
    payload: str,
    *,
    topic: str | None = f"thesis/{DEV}/data",
    decode_note: str | None = None,
) -> RawRow:
    """Eine Zeile von Hand; ohne ``topic`` eine SD-Zeile."""
    if topic is None:
        return RawRow(
            1, TS, "sd", payload, import_id=1, line_no=1, decode_note=decode_note
        )
    return RawRow(
        1,
        TS,
        "mqtt",
        payload,
        topic=topic,
        device_id=classify(topic).sender_device_id,
        decode_note=decode_note,
    )


def process(
    raws: list[RawRow], overlay: Overlay | None = None
) -> tuple[list[Effects], Overlay]:
    """Kern ohne DB und ohne Duplikaterkennung: parsen, abbilden, übernehmen."""
    overlay = overlay or Overlay(Cache())
    results = []
    for raw in raws:
        parsed = parse(raw)
        if isinstance(parsed, Outcome):
            results.append(Effects(parsed))
            continue
        effects = map_message(parsed, overlay)
        if effects.outcome.result == "ok":
            overlay.apply(effects)
        results.append(effects)
    return results, overlay


def sd_row(payload: bytes | str, raw_id: int, ts: datetime = TS) -> RawRow:
    """Dieselbe Nachricht als SD-Zeile (ohne Topic)."""
    text = payload.decode() if isinstance(payload, bytes) else payload
    return RawRow(raw_id, ts, "sd", text, import_id=1, line_no=raw_id)


def outcome_key(raw: RawRow, o: Outcome) -> RecordKey | None:
    """Schlüssel aus den Spalten der Stand-Zeile, wie ihn die DB-Suche nutzt."""
    if o.kind == "data" and o.device_id and o.run_id is not None and o.seq is not None:
        return DataKey(o.device_id, o.run_id, o.seq, raw.source)
    if o.kind and o.device_id and o.boot_id is not None and o.seq is not None:
        return BootKey(o.device_id, o.boot_id, o.kind, o.seq, raw.source)
    if o.kind and o.record_uuid:
        return UuidKey(o.kind, o.record_uuid)
    return None


@dataclass
class MemoryCopies:
    """``FirstCopies`` im Speicher: verhält sich wie die Suche in ``raw_processing``."""

    committed: list[tuple[RawRow, Outcome]] = field(default_factory=list)
    calls: list[list[Wanted]] = field(default_factory=list)

    def commit(self, outcomes: list[tuple[RawRow, Outcome]]) -> None:
        self.committed.extend(outcomes)

    def find(self, wanted: Sequence[Wanted]) -> dict[RecordKey, RawRow]:
        self.calls.append(list(wanted))
        found: dict[RecordKey, RawRow] = {}
        for w in wanted:
            for raw, o in self.committed:
                if (
                    o.result in FIRST_COPY_RESULTS
                    and outcome_key(raw, o) == w.key
                    and (w.since is None or raw.ts_received >= w.since)
                ):
                    found.setdefault(w.key, raw)
        return found

    def find_filler(self, first: FirstOf) -> int | None:
        for raw, o in self.committed:
            if (
                o.result in FIRST_COPY_RESULTS
                and (o.kind, o.device_id, o.boot_id, raw.source)
                == (first.kind, first.device_id, first.boot_id, first.source)
                and (first.seq is None or o.seq == first.seq)
            ):
                return raw.id
        return None


def run_batches(
    raws: list[RawRow],
    size: int,
    cache: Cache | None = None,
    copies: MemoryCopies | None = None,
) -> tuple[list[tuple[RawRow, Outcome]], Cache, MemoryCopies]:
    """Nachrichten in Batches der Größe ``size``, mit Cache und ersten Kopien wie in der DB."""
    cache = cache or Cache()
    copies = copies or MemoryCopies()
    outcomes: list[tuple[RawRow, Outcome]] = []
    for start in range(0, len(raws), size):
        result = process_batch(raws[start : start + size], cache, copies)
        result.overlay.commit()
        copies.commit(result.outcomes)
        outcomes.extend(result.outcomes)
    return outcomes, cache, copies
