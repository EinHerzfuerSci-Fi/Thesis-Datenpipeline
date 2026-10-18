"""Simulierter Laptop: ``cmd``, ``session``, ``annotation``, ``tag`` (``architecture.md`` §4.3).

Ersetzt die Laptop-CLI (``src/pipeline/control/``), solange es sie nicht gibt; die
Nachrichten folgen demselben Schema. Der Laptop hat eine eigene Verbindung zum Broker.

Störungen: :meth:`Laptop.resend_last` (QoS-1-Wiederholung) und
:meth:`Laptop.resend_last_changed` (gleiche ``id``, anderer Inhalt).
"""

import copy
import random
import uuid
from collections.abc import Callable, Sequence
from typing import Any

from picosim import faults, topics
from picosim.bus import Bus, Sent
from picosim.device import SCHEMA_VERSION, SimPico
from picosim.manifest import Manifest

SESSION_VARIETIES = ("normal", "calibration", "functional", "flowrate")


class Laptop:
    def __init__(
        self,
        bus: Bus,
        rng: random.Random,
        fleet: Callable[[], Sequence[SimPico]],
        manifest: Manifest | None = None,
    ) -> None:
        self.bus = bus
        self.rng = rng
        self._fleet = fleet
        self._manifest = manifest
        self._last: tuple[str, dict[str, Any]] | None = None

    def new_id(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def session(self, title: str, variety: str = "normal") -> str:
        session_id = self.new_id()
        self._send("session", {"id": session_id, "title": title, "variety": variety})
        return session_id

    def start(
        self,
        dev: str | None = None,
        dur: int | None = None,
        session: str | None = None,
        profile: str | None = None,
    ) -> str:
        """``cmd start`` an einen Pico bzw. mit ``dev = None`` an alle."""
        body = {
            "act": "start",
            "dur": dur,
            "session": session,
            "profile": profile,
            "run": None,
        }
        return self._command(dev, body)

    def stop(self, dev: str, run: int) -> str:
        body = {"act": "stop", "dur": None, "session": None, "profile": None, "run": run}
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
            p for p in self._fleet() if p.online and (dev is None or p.dev == dev)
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

    def resend_last(self) -> None:
        """Letzte Nachricht noch einmal mit denselben Bytes: ``duplicate``."""
        topic, message = self._require_last()
        self._fault("resend", topic)
        self.bus.laptop_link().publish(
            topic, faults.encode(message), expect=faults.DUPLICATE
        )

    def resend_last_changed(self, **changes: Any) -> None:
        """Letzte Nachricht mit gleicher ``id`` und geändertem Inhalt: ``conflict``."""
        topic, message = self._require_last()
        changed = {**copy.deepcopy(message), **changes}
        self._fault("resend_changed", f"{topic} {sorted(changes)}")
        self.bus.laptop_link().publish(
            topic, faults.encode(changed), expect=faults.CONFLICT
        )

    def _require_last(self) -> tuple[str, dict[str, Any]]:
        if self._last is None:
            msg = "Laptop hat noch nichts gesendet"
            raise RuntimeError(msg)
        return self._last

    def _fault(self, fault: str, detail: str) -> None:
        if self._manifest is not None:
            self._manifest.fault(self.bus.scheduler.now, "laptop", fault, detail)

    def _publish(self, topic: str, payload: dict[str, Any]) -> None:
        message = {"v": SCHEMA_VERSION, **payload}
        data = faults.encode(message)
        self._last = (topic, message)
        self.bus.generated.append(
            Sent(self.bus.scheduler.now, "laptop", topic, data, retain=False)
        )
        # Verbindung erst beim ersten Senden, damit `listen` keinen Laptop-Client öffnet.
        link = self.bus.laptop_link()
        link.publish(topic, data)

    def _now(self) -> float:
        return round(self.bus.scheduler.now, 3)
