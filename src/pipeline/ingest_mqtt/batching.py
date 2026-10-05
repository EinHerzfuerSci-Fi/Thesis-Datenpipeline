"""Micro-Batches aus der Queue bilden (ADR 0006, I4)."""

import queue
import threading
import time
from collections.abc import Callable


def collect_batch[T](
    items: queue.Queue[T],
    *,
    max_batch: int,
    max_delay_s: float,
    poll_s: float = 0.2,
    stop: threading.Event | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> list[T]:
    """Einen Batch holen; leer, wenn binnen ``poll_s`` nichts kam.

    Was schon in der Queue wartet, kommt immer mit. Die Frist ``max_delay_s`` läuft ab
    der ersten Nachricht **dieses** Batches und begrenzt nur das Warten auf neue. Der
    erste Prototyp maß die Frist ab dem Empfang der ältesten Nachricht; bei Rückstau war
    sie für jede wartende Nachricht schon abgelaufen, und jeder Batch bestand aus einer
    einzigen (~155 statt ~1.800 Nachrichten/s). Ist ``stop`` gesetzt, wird nicht mehr
    auf neue gewartet.
    """
    try:
        first = items.get(timeout=poll_s)
    except queue.Empty:
        return []
    batch = [first]
    deadline = clock() + max_delay_s
    while len(batch) < max_batch:
        try:
            batch.append(items.get_nowait())
            continue
        except queue.Empty:
            pass
        remaining = deadline - clock()
        if remaining <= 0 or (stop is not None and stop.is_set()):
            break
        try:
            batch.append(items.get(timeout=remaining))
        except queue.Empty:
            break
    return batch


def take_all[T](items: queue.Queue[T], max_batch: int) -> list[T]:
    """Ohne zu warten bis zu ``max_batch`` Elemente holen (zum Leeren beim Beenden)."""
    batch: list[T] = []
    while len(batch) < max_batch:
        try:
            batch.append(items.get_nowait())
        except queue.Empty:
            break
    return batch
