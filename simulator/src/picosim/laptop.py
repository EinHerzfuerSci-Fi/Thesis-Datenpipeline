"""Simulierter Laptop: ``cmd``, ``session``, ``annotation``, ``tag`` (``architecture.md`` §4.3).

Ersetzt die Laptop-CLI (``src/pipeline/control/``), solange es sie nicht gibt; die
Nachrichten folgen demselben Schema. Der Laptop hat eine eigene Verbindung zum Broker.
"""

import json
import random
import uuid
from collections.abc import Callable, Sequence
from typing import Any

from picosim import topics
from picosim.bus import Bus
from picosim.device import SCHEMA_VERSION, SimPico

SESSION_VARIETIES = ("normal", "calibration", "functional", "flowrate")


class Laptop:
    def __init__(
        self, bus: Bus, rng: random.Random, fleet: Callable[[], Sequence[SimPico]]
    ) -> None:
        self.bus = bus
        self.rng = rng
        self._fleet = fleet

    def new_id(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def session(self, title: str, variety: str = "normal") -> str:
        session_id = self.new_id()
        self._send("session", {"id": session_id, "title": title, "variety": variety})
        return session_id

    def start(
        self, dev: str | None = None, dur: int | None = None, session: str | None = None
    ) -> str:
        """``cmd start`` an einen Pico bzw. mit ``dev = None`` an alle."""
        body = {"act": "start", "dur": dur, "session": session, "run": None}
        return self._command(dev, body)

    def stop(self, dev: str, run: int) -> str:
        body = {"act": "stop", "dur": None, "session": None, "run": run}
        return self._command(dev, body)

    def annotate(
        self,
        text: str,
        dev: str | None = None,
        run: int | None = None,
        session: str | None = None,
        ts: float | None = None,
    ) -> str:
        annotation_id = self.new_id()
        body = {
            "id": annotation_id,
            "ts": self._now() if ts is None else ts,
            "text": text,
            "dev": dev,
            "run": run,
            "session": session,
        }
        self._send("annotation", body, with_ts=False)
        return annotation_id

    def tag(self, dev: str, run: int, key: str, value: str | None) -> str:
        tag_id = self.new_id()
        self._send(
            "tag", {"id": tag_id, "dev": dev, "run": run, "key": key, "value": value}
        )
        return tag_id

    def _command(self, dev: str | None, body: dict[str, Any]) -> str:
        cmd_id = self.new_id()
        name = "cmd" if dev else "cmd_all"
        receivers = [
            p for p in self._fleet() if p.powered and (dev is None or p.dev == dev)
        ]
        self._publish(
            topics.topic(name, dev), {"k": "cmd", "id": cmd_id, **body, "ts": self._now()}
        )
        if self.bus.delivers_async:
            self.bus.scheduler.expect(len(receivers))
        return cmd_id

    def _send(self, k: str, body: dict[str, Any], *, with_ts: bool = True) -> None:
        payload = {"k": k, **body}
        if with_ts:
            payload["ts"] = self._now()
        self._publish(topics.topic(k), payload)

    def _publish(self, topic: str, payload: dict[str, Any]) -> None:
        message = {"v": SCHEMA_VERSION, **payload}
        # Verbindung erst beim ersten Senden, damit `listen` keinen Laptop-Client öffnet.
        link = self.bus.laptop_link()
        link.publish(topic, json.dumps(message, separators=(",", ":")).encode())

    def _now(self) -> float:
        return round(self.bus.scheduler.now, 3)
