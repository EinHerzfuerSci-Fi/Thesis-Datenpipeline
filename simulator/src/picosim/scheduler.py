"""Ereignisschleife über alle simulierten Picos und den Laptop.

Die Simulationszeit ``now`` ist die „wahre“ Zeit der simulierten Welt in Unix-Sekunden.
Ereignisse kommen auf zwei Wegen:

- geplant mit :meth:`Scheduler.at` bzw. :meth:`Scheduler.after` (Messzyklen, Telemetrie,
  Aktionen eines Szenarios),
- von außen mit :meth:`Scheduler.post`, threadsicher (empfangene MQTT-Befehle); sie laufen
  zur aktuellen Simulationszeit.
"""

import heapq
import itertools
import logging
import queue
import threading
import time
from collections.abc import Callable
from enum import StrEnum

log = logging.getLogger(__name__)

type Action = Callable[[], object]
"""Rückgabewert wird ignoriert; so passen auch Lambdas wie `lambda: laptop.start(...)`."""

MAX_WAIT_S = 0.2


class Pace(StrEnum):
    """Wie schnell die Simulationszeit gegenüber der Wall-Clock läuft."""

    REALTIME = "realtime"
    """1:1 zur Wall-Clock."""
    FAST = "fast"
    """``speed``-mal schneller als die Wall-Clock."""
    INSTANT = "instant"
    """Ohne Warten; nur für Szenarien, nicht für ``listen``."""


class Scheduler:
    def __init__(
        self,
        start: float,
        pace: Pace = Pace.INSTANT,
        speed: float = 1.0,
        delivery_timeout_s: float = 10.0,
    ) -> None:
        self.now = start
        self.pace = pace
        self._speed = 1.0 if pace is Pace.REALTIME else speed
        self._delivery_timeout_s = delivery_timeout_s
        self._heap: list[tuple[float, int, Action]] = []
        self._counter = itertools.count()
        self._inbox: queue.Queue[Action] = queue.Queue()
        self._expected = 0
        self._wall_start = time.monotonic()
        self._sim_start = start

    # Planen

    def at(self, t: float, action: Action) -> None:
        heapq.heappush(self._heap, (max(t, self.now), next(self._counter), action))

    def after(self, delay: float, action: Action) -> None:
        self.at(self.now + delay, action)

    def post(self, action: Action) -> None:
        """Von einem anderen Thread aus: ``action`` zur aktuellen Simulationszeit ausführen."""
        self._inbox.put(action)

    def expect(self, count: int) -> None:
        """Nach dem laufenden Ereignis auf ``count`` Zustellungen über :meth:`post` warten.

        Ein Befehl vom simulierten Laptop läuft über den Broker; ohne Warten liefe die
        Simulation im Modus ``instant`` an ihm vorbei.
        """
        self._expected += count

    # Ausführen

    def run(
        self, until: float | None = None, stop: threading.Event | None = None
    ) -> None:
        """Ereignisse abarbeiten bis ``until`` (Simulationszeit) bzw. bis ``stop`` gesetzt ist.

        Ohne ``until`` läuft die Schleife, bis ``stop`` gesetzt ist, und wartet dabei auf
        Ereignisse von außen (``listen``).
        """
        self._wall_start = time.monotonic()
        self._sim_start = self.now
        while stop is None or not stop.is_set():
            self._drain_inbox()
            if not self._heap:
                if until is None:
                    self._run_next_posted(timeout=MAX_WAIT_S)
                    continue
                break
            t = self._heap[0][0]
            if until is not None and t > until:
                break
            if self.pace is not Pace.INSTANT:
                wait = (t - self._wall_sim_time()) / self._speed
                # In Häppchen warten, damit `stop` und Strg+C schnell greifen.
                if wait > 0 and (
                    self._run_next_posted(timeout=min(wait, MAX_WAIT_S))
                    or wait > MAX_WAIT_S
                ):
                    continue
            _, _, action = heapq.heappop(self._heap)
            self.now = max(self.now, t)
            action()
            self._await_expected()
        if until is not None:
            self.now = max(self.now, until)

    def _wall_sim_time(self) -> float:
        return self._sim_start + (time.monotonic() - self._wall_start) * self._speed

    def _run_posted(self, action: Action) -> None:
        if self.pace is not Pace.INSTANT:
            self.now = max(self.now, self._wall_sim_time())
        action()

    def _run_next_posted(self, timeout: float) -> bool:
        try:
            action = self._inbox.get(timeout=timeout)
        except queue.Empty:
            return False
        self._run_posted(action)
        self._await_expected()
        return True

    def _drain_inbox(self) -> None:
        while True:
            try:
                action = self._inbox.get_nowait()
            except queue.Empty:
                return
            self._run_posted(action)

    def _await_expected(self) -> None:
        while self._expected > 0:
            try:
                action = self._inbox.get(timeout=self._delivery_timeout_s)
            except queue.Empty:
                log.warning(
                    "%d erwartete Zustellung(en) nach %.0f s nicht angekommen",
                    self._expected,
                    self._delivery_timeout_s,
                )
                self._expected = 0
                return
            self._expected -= 1
            self._run_posted(action)
