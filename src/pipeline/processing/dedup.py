"""Duplikaterkennung (docs/plan-processor.md 5.5, P7).

Eine Nachricht ist eine Kopie, wenn aus derselben ``source`` schon eine Nachricht mit
gleichem Schlüssel verarbeitet wurde, die als erste Kopie zählt (``ok`` oder
``superseded``). Gleiche Modelle → ``duplicate``, sonst ``conflict``; ``duplicate_of`` ist
die ``raw_id`` der ersten Kopie.

Gesucht wird zuerst unter den schon verarbeiteten Nachrichten (``FirstCopies``, in der
DB: ``raw_processing`` über die partiellen Indizes), dann im laufenden Batch. Die
Untergrenze für ``ts_received`` ist ``created_at`` des Boots bzw. der Messreihe minus
das Fenster W; ist der Bereich noch unbekannt, kann es keine erste Kopie geben.
"""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Protocol

from pipeline.processing.keys import DataKey, RecordKey, UuidKey
from pipeline.processing.parse import Parsed, parse
from pipeline.processing.rows import Outcome, RawRow
from pipeline.processing.state import Cache, FirstOf

FIRST_COPY_RESULTS = frozenset({"ok", "superseded"})


@dataclass(frozen=True, slots=True)
class Wanted:
    """Ein Schlüssel, dessen erste Kopie gesucht wird; ``since`` ist die Untergrenze für
    ``ts_received`` (``None``: ohne, bei Laptop-Nachrichten)."""

    key: RecordKey
    since: datetime | None


class FirstCopies(Protocol):
    """Schon verarbeitete erste Kopien (in der DB: ``raw_processing`` + ``raw_messages``)."""

    def find(self, wanted: Sequence[Wanted]) -> dict[RecordKey, RawRow]:
        """Je Schlüssel die erste Kopie als Zeile aus ``raw_messages``, sofern vorhanden."""
        ...

    def find_filler(self, first: FirstOf) -> int | None:
        """``raw_id`` der Nachricht, die ``info`` bzw. Start/Ende gefüllt hat (O5)."""
        ...


def wanted(parsed: Iterable[Parsed], cache: Cache, window: timedelta) -> list[Wanted]:
    """Schlüssel eines Batches, deren erste Kopie schon verarbeitet sein kann."""
    result: dict[RecordKey, Wanted] = {}
    for p in parsed:
        key = p.key
        if key is None or key in result:
            continue
        if isinstance(key, UuidKey):
            result[key] = Wanted(key, None)
            continue
        scope = (
            cache.runs.get(key.scope)
            if isinstance(key, DataKey)
            else cache.boots.get(key.scope)
        )
        if scope is not None:  # unbekannter Bereich: keine erste Kopie möglich
            result[key] = Wanted(key, scope.created_at - window)
    return list(result.values())


@dataclass
class Registry:
    """Erste Kopien: schon verarbeitete (aus ``FirstCopies``) und die des Batches."""

    known: dict[RecordKey, RawRow] = field(default_factory=dict)
    batch: dict[RecordKey, Parsed] = field(default_factory=dict)

    def check(self, parsed: Parsed) -> Outcome | None:
        """``duplicate``/``conflict``, wenn es eine erste Kopie gibt, sonst ``None``."""
        key = parsed.key
        if key is None:
            return None
        if key in self.known:
            first_row = self.known[key]
            first = parse(first_row)
            same = isinstance(first, Parsed) and first.model == parsed.model
            return _copy(parsed, first_row.id, same=same)
        if key in self.batch:
            first = self.batch[key]
            return _copy(parsed, first.row.id, same=first.model == parsed.model)
        return None

    def remember(self, parsed: Parsed, outcome: Outcome) -> None:
        """Eine Nachricht mit ``ok``/``superseded`` ist erste Kopie ihres Schlüssels."""
        key = parsed.key
        if key is not None and outcome.result in FIRST_COPY_RESULTS:
            self.batch.setdefault(key, parsed)


def _copy(parsed: Parsed, first_id: int, *, same: bool) -> Outcome:
    return parsed.outcome().with_result("duplicate" if same else "conflict", first_id)


def resolve(
    outcome: Outcome,
    first: FirstOf | UuidKey | None,
    registry: Registry,
    copies: FirstCopies,
) -> Outcome:
    """``duplicate_of`` eines ``conflict`` aus der Abbildung nachtragen (O5).

    Füllte die Nachricht im laufenden Prozess, kennt die Abbildung ``duplicate_of``
    schon; gesucht wird nur, wenn der Zustand aus der DB geladen wurde."""
    raw_id: int | None
    if first is None:
        raw_id = None
    elif isinstance(first, UuidKey):
        found = registry.known.get(first) or copies.find([Wanted(first, None)]).get(first)
        in_batch = registry.batch.get(first)
        raw_id = found.id if found else (in_batch.row.id if in_batch else None)
    else:
        raw_id = copies.find_filler(first)
    if raw_id is None:
        return outcome.failed(
            "mapping",
            "first_copy_missing",
            "Füllende Nachricht derselben Quelle nicht gefunden",
        )
    return outcome.with_result("conflict", raw_id)
