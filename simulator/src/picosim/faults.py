"""Gezielte Störungen und das erwartete Ergebnis in der Pipeline (``plan-simulator.md`` §6).

Ein Datensatz entsteht im Gerät spec-treu; die Regeln hier verändern danach das ``dict``
bzw. die Bytes, bevor sie gesendet werden: verwerfen, doppelt senden, mit anderem Inhalt
wiederholen, kaputt machen, auf das falsche Topic legen. Jede gesendete Nachricht trägt
ihr erwartetes Ergebnis in ``raw_processing`` (:class:`Expect`); das Manifest sammelt
dazu, welche Störung wann griff und welche Datensätze verloren gingen.

Störungen, die einen Zustand des Picos brauchen (Verbindungsabbruch, ``run`` über einen
Neustart, falsche ROM, zweites Ack, zweite ``info``), stehen in :class:`picosim.device.SimPico`.

Die Fehlercodes folgen ``docs/plan-processor.md`` (5.1, 5.3). ``code = None`` heißt: nicht
festgelegt, z. B. der Typ eines Pydantic-Fehlers bei ``schema``.
"""

import copy
import json
import random
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import Any

from picosim import topics


@dataclass(frozen=True)
class Expect:
    """Erwartete Stand-Zeile einer Nachricht in ``raw_processing``."""

    result: str = "ok"
    stage: str | None = None
    code: str | None = None

    def to_json(self) -> dict[str, str | None]:
        return {"result": self.result, "stage": self.stage, "code": self.code}


OK = Expect()
DUPLICATE = Expect("duplicate")
CONFLICT = Expect("conflict")
IGNORED = Expect("ignored")


def error(stage: str, code: str | None = None) -> Expect:
    return Expect("error", stage, code)


# Fehlercodes aus docs/plan-processor.md, 5.1 und 5.3.
JSON_INVALID = error("json", "json_invalid")
SCHEMA = error("schema")
STATUS_VALUE = error("schema", "status_value")
TOPIC_DEV = error("mapping", "topic_dev")
TOPIC_KIND = error("mapping", "topic_kind")
TOPIC_ALARM_ID = error("mapping", "topic_alarm_id")
RUN_BOOT_MISMATCH = error("mapping", "run_boot_mismatch")
DS18B20_ROM_MISMATCH = error("mapping", "ds18b20_rom_mismatch")
# Constraint-Namen aus db/raw/migrations/ (bei UNIQUE von PostgreSQL vergeben).
RUN_END_BEFORE_START = error("db", "runs_end_after_start")
SECOND_ACK = error("db", "command_acks_cmd_id_device_id_source_key")


@dataclass(frozen=True)
class Outgoing:
    """Eine Nachricht auf dem Weg zum Broker."""

    topic: str
    payload: bytes
    retain: bool
    expect: Expect = OK
    original: bool = True
    """``True`` für die Übertragung des erzeugten Datensatzes (auch verändert), ``False``
    für zusätzlich eingefügte Kopien."""


type Action = Callable[[Outgoing, dict[str, Any]], list[Outgoing]]
type Change = Callable[[dict[str, Any]], None]


@dataclass
class Rule:
    """Wendet ``action`` auf Datensätze an, die ``kind``, ``seq``, ``run`` und ``ev``
    erfüllen; höchstens ``times``-mal (``None`` = immer) bzw. mit Wahrscheinlichkeit
    ``rate``."""

    name: str
    kind: str
    action: Action
    seq: int | range | None = None
    run: int | None = None
    ev: str | None = None
    rate: float | None = None
    times: int | None = 1

    def matches(self, record: dict[str, Any], rng: random.Random) -> bool:
        if self.times == 0 or record.get("k") != self.kind:
            return False
        if self.ev is not None and record.get("ev") != self.ev:
            return False
        if self.run is not None and record.get("run") != self.run:
            return False
        seq = record.get("seq")
        if isinstance(self.seq, range) and seq not in self.seq:
            return False
        if isinstance(self.seq, int) and seq != self.seq:
            return False
        return self.rate is None or rng.random() < self.rate


@dataclass(frozen=True)
class Applied:
    """Eine Störung hat gegriffen."""

    name: str
    record: dict[str, Any]


@dataclass
class FaultPlan:
    """Regeln eines Picos; :meth:`apply` läuft für jeden erzeugten Datensatz."""

    rng: random.Random
    rules: list[Rule] = field(default_factory=list)

    def apply(
        self, record: dict[str, Any], out: Outgoing
    ) -> tuple[list[Outgoing], list[Applied]]:
        """Nachrichten, die tatsächlich gesendet werden, und die Störungen, die griffen.

        Die erste passende Regel gewinnt; jede Nachricht trifft höchstens eine Störung.
        """
        for rule in self.rules:
            if rule.matches(record, self.rng):
                if rule.times is not None:
                    rule.times -= 1
                return rule.action(out, record), [Applied(rule.name, record)]
        return [out], []

    def add(self, rule: Rule) -> FaultPlan:
        self.rules.append(rule)
        return self

    # Regeln

    def drop(
        self,
        kind: str,
        *,
        seq: int | range | None = None,
        run: int | None = None,
        ev: str | None = None,
        rate: float | None = None,
        times: int | None = 1,
    ) -> FaultPlan:
        """Nachricht geht verloren (MQTT): erscheint nicht in ``raw_messages``."""
        return self.add(Rule("drop", kind, lambda _o, _r: [], seq, run, ev, rate, times))

    def duplicate(
        self, kind: str, *, seq: int | None = None, run: int | None = None
    ) -> FaultPlan:
        """QoS-1-Wiederholung: dieselben Bytes zweimal; die zweite ist ``duplicate``."""

        def action(out: Outgoing, _record: dict[str, Any]) -> list[Outgoing]:
            return [out, replace(out, expect=DUPLICATE, original=False)]

        return self.add(Rule("duplicate", kind, action, seq, run))

    def conflict(
        self, kind: str, change: Change, *, seq: int | None = None, run: int | None = None
    ) -> FaultPlan:
        """Gleicher Schlüssel, anderer Inhalt (doppelt vergebenes ``seq``): die zweite
        Nachricht ist ``conflict``."""

        def action(out: Outgoing, record: dict[str, Any]) -> list[Outgoing]:
            second = _changed(record, change)
            return [out, replace(out, payload=second, expect=CONFLICT, original=False)]

        return self.add(Rule("conflict", kind, action, seq, run))

    def corrupt_json(
        self, kind: str, *, seq: int | None = None, run: int | None = None
    ) -> FaultPlan:
        """Kaputtes JSON statt des Datensatzes (abgeschnitten): ``error``/``json``."""

        def action(out: Outgoing, _record: dict[str, Any]) -> list[Outgoing]:
            return [
                replace(
                    out, payload=out.payload[: len(out.payload) // 2], expect=JSON_INVALID
                )
            ]

        return self.add(Rule("corrupt_json", kind, action, seq, run))

    def violate_schema(
        self, kind: str, change: Change, *, seq: int | None = None, run: int | None = None
    ) -> FaultPlan:
        """Gültiges JSON, das das Schema verletzt (z. B. ``rh`` = 55): ``error``/``schema``."""

        def action(out: Outgoing, record: dict[str, Any]) -> list[Outgoing]:
            return [replace(out, payload=_changed(record, change), expect=SCHEMA)]

        return self.add(Rule("violate_schema", kind, action, seq, run))

    def wrong_dev(
        self, kind: str, other_dev: str, *, seq: int | None = None, run: int | None = None
    ) -> FaultPlan:
        """``dev`` im Payload ist ein anderes Gerät als im Topic: ``error``/``mapping``.

        Verändert wird der Payload, nicht das Topic: Unter den ACLs des Brokers darf ein
        Pico nur unter seiner eigenen ID senden (ADR 0007).
        """

        def change(record: dict[str, Any]) -> None:
            record["dev"] = other_dev

        def action(out: Outgoing, record: dict[str, Any]) -> list[Outgoing]:
            return [replace(out, payload=_changed(record, change), expect=TOPIC_DEV)]

        return self.add(Rule("wrong_dev", kind, action, seq, run))

    def wrong_topic(
        self, kind: str, as_kind: str, *, seq: int | None = None, run: int | None = None
    ) -> FaultPlan:
        """Datensatz auf dem Topic einer anderen Art: ``error``/``mapping``."""

        def action(out: Outgoing, record: dict[str, Any]) -> list[Outgoing]:
            topic = topics.topic(as_kind, record["dev"])
            return [
                replace(
                    out, topic=topic, retain=as_kind in topics.RETAINED, expect=TOPIC_KIND
                )
            ]

        return self.add(Rule("wrong_topic", kind, action, seq, run))

    def wrong_alarm_topic(self, other_alarm_id: str) -> FaultPlan:
        """Nächster ``alert`` auf dem Sub-Topic eines anderen Alarms: ``error``/``mapping``."""

        def action(out: Outgoing, record: dict[str, Any]) -> list[Outgoing]:
            topic = topics.topic("alert", record["dev"], other_alarm_id)
            return [replace(out, topic=topic, expect=TOPIC_ALARM_ID)]

        return self.add(Rule("wrong_alarm_topic", "alert", action))

    def end_before_start(self, *, run: int | None = None) -> FaultPlan:
        """Ende einer Messreihe mit ``up`` = 0, also vor ihrem Start: ``error``/``db``."""

        def change(record: dict[str, Any]) -> None:
            record["up"] = 0.0

        def action(out: Outgoing, record: dict[str, Any]) -> list[Outgoing]:
            return [
                replace(
                    out, payload=_changed(record, change), expect=RUN_END_BEFORE_START
                )
            ]

        return self.add(Rule("end_before_start", "run", action, run=run, ev="end"))


def _changed(record: dict[str, Any], change: Change) -> bytes:
    changed = copy.deepcopy(record)
    change(changed)
    return encode(changed)


def encode(message: dict[str, Any]) -> bytes:
    """Wie die Firmware: kompaktes JSON."""
    return json.dumps(message, separators=(",", ":")).encode()
