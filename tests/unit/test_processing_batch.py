"""Batch mit Fake-Store (plan-processor.md 6.2, 6.3): Halbieren bis zur abgelehnten
Nachricht, Reihenfolge, Cache je Hälfte, Fehler-Stand-Zeile, Anhalten."""

from collections.abc import Sequence
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass, field
from typing import Any

import psycopg
import pytest
from processing_helpers import MemoryCopies, rows, scenario

from pipeline.processing.batch import Halted, run_batch
from pipeline.processing.core import BatchResult
from pipeline.processing.parse import Parsed
from pipeline.processing.rows import Outcome, RawRow
from pipeline.processing.state import Cache

LOST = "Verbindung weg"
REJECTED = "abgelehnt"


@dataclass
class FakeStore:
    """Schreibt in den Speicher; lehnt Batches ab, die eine Nachricht aus ``reject``
    enthalten, und Fehler-Stand-Zeilen aus ``reject_outcome``."""

    reject: set[int] = field(default_factory=set)
    reject_outcome: set[int] = field(default_factory=set)
    transient: bool = False
    memory: MemoryCopies = field(default_factory=MemoryCopies)
    writes: list[list[int]] = field(default_factory=list)

    def transaction(self) -> AbstractContextManager[Any]:
        return nullcontext()

    def load(self, cache: Cache, parsed: Sequence[Parsed]) -> None:
        pass

    def copies(self) -> MemoryCopies:
        return self.memory

    def write(self, result: BatchResult) -> None:
        ids = [raw.id for raw, _ in result.outcomes]
        self.writes.append(ids)
        if self.transient:
            raise psycopg.OperationalError(LOST)
        if self.reject & set(ids):
            raise psycopg.errors.CheckViolation(REJECTED)
        self.memory.commit(result.outcomes)

    def write_outcomes(self, outcomes: list[tuple[RawRow, Outcome]]) -> None:
        if {raw.id for raw, _ in outcomes} & self.reject_outcome:
            raise psycopg.errors.CheckViolation(REJECTED)
        self.memory.commit(outcomes)


def _raws(name: str = "happy_path") -> list[RawRow]:
    return [raw for _, raw in rows(scenario(name))]


def test_ohne_fehler_ein_schreibvorgang():
    raws = _raws()
    store = FakeStore()
    outcomes = run_batch(store, raws, Cache())
    assert [raw.id for raw, _ in outcomes] == [raw.id for raw in raws]
    assert store.writes == [[raw.id for raw in raws]]


def test_halbieren_bis_zur_nachricht():
    raws = _raws()
    bad = raws[17].id
    store = FakeStore(reject={bad})
    cache = Cache()
    outcomes = run_batch(store, raws, cache)
    assert [raw.id for raw, _ in outcomes] == [raw.id for raw in raws]
    by_id = {raw.id: o for raw, o in outcomes}
    assert (by_id[bad].result, by_id[bad].error_stage) == ("error", "db")
    assert by_id[bad].error_code == "23514"
    assert all(o.result == "ok" for i, o in by_id.items() if i != bad)
    # Höchstens log2(n) + 1 Ebenen; jede Hälfte ohne die Nachricht wird einmal geschrieben.
    assert len(store.writes) <= 2 * len(raws).bit_length() + 1
    # Der Cache kennt, was committet wurde (Gerät, Boot, Messreihe).
    assert cache.devices and cache.boots and cache.runs


def test_schluessel_der_abgelehnten_nachricht():
    raws = _raws()
    data = next(raw for raw in raws if (raw.topic or "").endswith("/data"))
    outcomes = run_batch(FakeStore(reject={data.id}), raws, Cache())
    (o,) = [o for raw, o in outcomes if raw.id == data.id]
    assert (o.kind, o.run_id, o.seq) == ("data", 0, 0)
    assert o.device_id is not None and o.error


def test_mehrere_abgelehnte_nachrichten():
    raws = _raws()
    bad = {raws[3].id, raws[4].id, raws[40].id}
    outcomes = run_batch(FakeStore(reject=bad), raws, Cache())
    errors = {raw.id for raw, o in outcomes if o.result == "error"}
    assert errors == bad


def test_anhalten_wenn_auch_die_fehler_stand_zeile_scheitert():
    raws = _raws()
    bad = raws[5].id
    with pytest.raises(Halted) as caught:
        run_batch(FakeStore(reject={bad}, reject_outcome={bad}), raws, Cache())
    assert caught.value.raw.id == bad


def test_voruebergehender_fehler_geht_an_den_dienst():
    cache = Cache()
    with pytest.raises(psycopg.OperationalError):
        run_batch(FakeStore(transient=True), _raws(), cache)
    # Nichts aus dem Batch ist in den Cache gelangt.
    assert (cache.devices, cache.boots, cache.runs) == (set(), {}, {})


def test_leerer_batch():
    assert run_batch(FakeStore(), [], Cache()) == []
