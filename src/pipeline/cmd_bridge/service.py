"""Ablauf von ``POST /commands`` ohne HTTP (ADR 0011, B, C, C-1, C-2, H).

Reihenfolge, damit bei einem Fehler vor dem ersten Publish nichts gesendet ist:

1. Token prüfen (``401``)
2. Anfrage prüfen und alle Nachrichten bauen (``400``)
3. Broker verbunden? (``503``); bei ``stop`` laufende Messreihen lesen (``503``)
4. ggf. Session senden (``503``, wenn sie scheitert, dann kein Befehl)
5. je Gerät ein Befehl, Ergebnis je Gerät im Body (``200``)
"""

import hmac
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Annotated, Any, Literal, Protocol

from datenspec.models.laptop import CmdStart, CmdStop
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError

from pipeline.cmd_bridge import metrics
from pipeline.cmd_bridge.runs import RunLookupError
from pipeline.control.commands import InvalidCommand, new_session, new_start, new_stop
from pipeline.control.publisher import PublishResult

log = logging.getLogger(__name__)

DeviceId = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{16}$")]


class Publisher(Protocol):
    @property
    def connected(self) -> bool: ...

    def send_cmd(self, target: str, message: BaseModel) -> PublishResult: ...

    def send_session(self, message: BaseModel) -> PublishResult: ...


class Runs(Protocol):
    def active_runs(self, devices: Sequence[str]) -> dict[str, int]: ...


# Anfrage ------------------------------------------------------------------------------


class NewSession(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    title: str
    variety: str


class CommandRequest(BaseModel):
    """Body von ``POST /commands`` (ADR 0011, C). Unbekannte Felder sind ein Fehler."""

    model_config = ConfigDict(extra="forbid", strict=True)

    # Jede device_id einzeln geprüft; all und fremde Segmente sind ungültig.
    devices: Annotated[list[DeviceId], Field(min_length=1)]
    act: Literal["start", "stop"]
    dur: int | None = None
    profile: str | None = None
    new_session: NewSession | None = None


# Antwort ------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Response:
    status: int
    body: dict[str, Any]


def _rejected(status: int, error: str, details: list[str] | None = None) -> Response:
    metrics.REQUESTS.labels(status=str(status)).inc()
    body: dict[str, Any] = {"error": error}
    if details:
        body["details"] = details
    return Response(status, body)


def _result(
    device_id: str,
    status: str,
    *,
    cmd_id: str | None = None,
    run: int | None = None,
    reason: str | None = None,
) -> dict[str, Any]:
    return {
        "device_id": device_id,
        "cmd_id": cmd_id,
        "run": run,
        "status": status,
        "reason": reason,
    }


# Ablauf -------------------------------------------------------------------------------


class CommandBridge:
    def __init__(self, token: str, publisher: Publisher, runs: Runs) -> None:
        self._expected = f"Bearer {token}".encode()
        self._publisher = publisher
        self._runs = runs

    def authorized(self, header: str | None) -> bool:
        # Konstante Zeit: Die Dauer verrät nicht, wie viele Zeichen stimmen (E).
        return header is not None and hmac.compare_digest(header.encode(), self._expected)

    def handle(self, authorization: str | None, body: bytes) -> Response:
        if not self.authorized(authorization):
            log.warning("Anfrage ohne gültiges Token abgewiesen")
            return _rejected(401, "Token fehlt oder ist falsch")

        try:
            request = CommandRequest.model_validate_json(body)
        except ValidationError as exc:
            details = [
                f"{'.'.join(str(p) for p in err['loc']) or 'body'}: {err['msg']}"
                for err in exc.errors(include_input=False)
            ]
            log.warning("Ungültige Anfrage abgewiesen", extra={"details": details})
            return _rejected(400, "Ungültige Anfrage", details)

        if request.act == "start":
            return self._start(request)
        return self._stop(request)

    def _start(self, request: CommandRequest) -> Response:
        devices = request.devices
        if len(set(devices)) != len(devices):
            return self._invalid("Geräte doppelt in devices")

        # Alles bauen und prüfen, bevor etwas gesendet wird.
        try:
            session = (
                new_session(request.new_session.title, request.new_session.variety)
                if request.new_session is not None
                else None
            )
            session_id = session.id if session is not None else None
            commands = [
                (
                    device,
                    new_start(
                        duration=request.dur, profile=request.profile, session=session_id
                    ),
                )
                for device in devices
            ]
        except InvalidCommand as exc:
            return self._invalid(str(exc))

        if not self._publisher.connected:
            return self._broker_unavailable()

        if session is not None:
            sent = self._publisher.send_session(session)
            metrics.SESSIONS.labels(result="sent" if sent.ok else "error").inc()
            if not sent.ok:
                log.error(
                    "Session nicht gesendet, keine Befehle",
                    extra={"session_id": session_id, "reason": sent.reason},
                )
                return _rejected(503, "Session nicht gesendet", [sent.reason])
            log.info(
                "Session gesendet",
                extra={"session_id": session_id, "variety": session.variety},
            )

        results = [
            self._send("start", device, command, run=None) for device, command in commands
        ]
        return self._done("start", results, session_id)

    def _stop(self, request: CommandRequest) -> Response:
        devices = request.devices
        if len(set(devices)) != len(devices):
            return self._invalid("Geräte doppelt in devices")
        extra = [
            name
            for name in ("dur", "profile", "new_session")
            if getattr(request, name) is not None
        ]
        if extra:
            return self._invalid(f"stop erlaubt kein {', '.join(extra)}")

        if not self._publisher.connected:
            return self._broker_unavailable()
        try:
            active = self._runs.active_runs(devices)
        except RunLookupError:
            return _rejected(503, "Rohdaten-DB nicht erreichbar")

        results: list[dict[str, Any]] = []
        for device in devices:
            run = active.get(device)
            if run is None:
                metrics.COMMANDS.labels(act="stop", result="no_active_run").inc()
                log.info("Keine laufende Messreihe", extra={"device_id": device})
                results.append(_result(device, "no_active_run"))
                continue
            results.append(self._send("stop", device, new_stop(run), run=run))
        return self._done("stop", results, None)

    def _send(
        self, act: str, device: str, command: CmdStart | CmdStop, *, run: int | None
    ) -> dict[str, Any]:
        cmd_id = command.id
        sent = self._publisher.send_cmd(device, command)
        status = "sent" if sent.ok else "error"
        metrics.COMMANDS.labels(act=act, result=status).inc()
        fields = {"device_id": device, "cmd_id": cmd_id, "act": act, "run": run}
        if sent.ok:
            log.info("Befehl gesendet", extra=fields)
            return _result(device, "sent", cmd_id=cmd_id, run=run)
        log.error("Befehl nicht gesendet", extra={**fields, "reason": sent.reason})
        return _result(device, "error", cmd_id=cmd_id, run=run, reason=sent.reason)

    def _done(
        self, act: str, results: list[dict[str, Any]], session_id: str | None
    ) -> Response:
        metrics.REQUESTS.labels(status="200").inc()
        counts: dict[str, int] = {}
        for item in results:
            counts[item["status"]] = counts.get(item["status"], 0) + 1
        log.info(
            "Anfrage abgearbeitet",
            extra={"act": act, "devices": len(results), "results": counts},
        )
        return Response(200, {"session_id": session_id, "results": results})

    @staticmethod
    def _invalid(error: str) -> Response:
        log.warning("Ungültige Anfrage abgewiesen", extra={"details": [error]})
        return _rejected(400, "Ungültige Anfrage", [error])

    @staticmethod
    def _broker_unavailable() -> Response:
        log.warning("Anfrage abgewiesen, Broker nicht verbunden")
        return _rejected(503, "Broker nicht verbunden")
