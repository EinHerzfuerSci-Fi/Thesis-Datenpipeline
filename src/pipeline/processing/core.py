"""Verarbeitung eines Batches ohne DB (docs/plan-processor.md 5): parsen, Kopien
erkennen, der Reihe nach abbilden.

Voraussetzung: Der Cache enthält alle Geräte, Boots, Messreihen und Sessions des
Batches, die es in der DB gibt (lädt ``batch`` vor dem Aufruf). ``FirstCopies`` liefert
die schon verarbeiteten ersten Kopien. Das Ergebnis sind die Stand-Zeilen in der
Reihenfolge der Nachrichten und das ``Overlay`` mit allen Änderungen; geschrieben und in
den Cache übernommen wird erst danach.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import timedelta

from pipeline.common.config.pipeline import PROCESSING_WINDOW_S
from pipeline.processing.dedup import FirstCopies, Registry, resolve, wanted
from pipeline.processing.mapping import map_message
from pipeline.processing.parse import Parsed, parse
from pipeline.processing.rows import Outcome, RawRow
from pipeline.processing.state import Cache, Overlay

WINDOW = timedelta(seconds=PROCESSING_WINDOW_S)


@dataclass
class BatchResult:
    outcomes: list[tuple[RawRow, Outcome]]
    overlay: Overlay


def process_batch(
    raws: Sequence[RawRow],
    cache: Cache,
    copies: FirstCopies,
    *,
    window: timedelta = WINDOW,
    parsed: Sequence[Parsed | Outcome] | None = None,
) -> BatchResult:
    """``parsed``: schon gelesene Nachrichten (``parse`` je Zeile), sonst liest der Kern."""
    overlay = Overlay(cache)
    if parsed is None:
        parsed = [parse(raw) for raw in raws]
    readable = [p for p in parsed if isinstance(p, Parsed)]
    registry = Registry(known=copies.find(wanted(readable, cache, window)))
    outcomes: list[tuple[RawRow, Outcome]] = []
    for raw, p in zip(raws, parsed, strict=True):
        if isinstance(p, Outcome):
            outcomes.append((raw, p))
            continue
        outcome = registry.check(p)
        if outcome is None:
            effects = map_message(p, overlay)
            outcome = effects.outcome
            if outcome.result == "ok":
                overlay.apply(effects)
            elif outcome.result == "conflict" and outcome.duplicate_of is None:
                outcome = resolve(outcome, effects.first_of, registry, copies)
            registry.remember(p, outcome)
        outcomes.append((raw, outcome))
    return BatchResult(outcomes, overlay)
