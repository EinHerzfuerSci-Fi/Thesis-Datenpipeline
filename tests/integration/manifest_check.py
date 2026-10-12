"""Manifest von picosim gegen die Rohdaten-DB (plan-simulator.md 7, Schritt 4).

Gehört zu den Tests, nicht zu ``picosim``, weil es das DB-Schema kennt. Zugeordnet wird
über ``(topic, payload)``: Nachrichten desselben Senders kommen in Sendereihenfolge an
(QoS 1, ein Client je Pico), gleiche Bytes also in der Reihenfolge ihrer Erwartungen.
"""

from collections import defaultdict, deque

from containers import RawDb

from picosim.bus import Sent
from picosim.faults import DUPLICATE, OK, Expect
from picosim.manifest import Manifest
from pipeline.common.decode import decode_payload

_ROWS = (
    "SELECT m.id, m.topic, m.payload, p.result, p.error_stage, p.error_code,"
    " p.duplicate_of FROM raw_messages m JOIN raw_processing p"
    " ON p.raw_id = m.id AND p.ts_received = m.ts_received"
    " WHERE m.source = 'mqtt' ORDER BY m.ts_received, m.id"
)


def redelivered(manifest: Manifest) -> list[Sent]:
    """Was der Broker beim Neustart des Ingestors erneut zustellt, mit erwartetem
    Ergebnis: Kopien gültiger erster Kopien sind ``duplicate``, ``status`` hat keinen
    Schlüssel (``ok``), alles andere endet wie beim ersten Mal."""
    result = []
    for s in manifest.retained_last().values():
        if s.topic.endswith("/status"):
            expect = OK if s.expect.result == "ok" else s.expect
        elif s.expect.result in {"ok", "superseded"}:
            expect = DUPLICATE
        else:
            expect = s.expect
        result.append(Sent(s.t, s.sender, s.topic, s.payload, s.retain, s.will, expect))
    return result


def assert_db_matches_manifest(
    raw_db: RawDb, manifest: Manifest, extra: list[Sent] | None = None
) -> None:
    """Jede gesendete Nachricht (und ``extra``) steht genau einmal mit ihrem erwarteten
    Ergebnis in ``raw_processing``; ``duplicate_of`` zeigt auf eine frühere Nachricht."""
    expected: dict[tuple[str, str], deque[Expect]] = defaultdict(deque)
    for s in [*manifest.sent, *(extra or [])]:
        expected[s.topic, decode_payload(s.payload).text].append(s.expect)
    with raw_db.connect() as conn:
        rows = conn.execute(_ROWS).fetchall()
    problems = []
    for raw_id, topic, payload, result, stage, code, duplicate_of in rows:
        queue = expected.get((topic, payload))
        if not queue:
            problems.append(f"unerwartet: {topic} {payload[:60]!r} → {result}")
            continue
        e = queue.popleft()
        if (result, stage) != (e.result, e.stage) or (
            e.code is not None and code != e.code
        ):
            problems.append(
                f"{topic} {payload[:60]!r}: {result}/{stage}/{code}, erwartet {e}"
            )
        if result in {"duplicate", "conflict"} and not (
            duplicate_of is not None and duplicate_of < raw_id
        ):
            problems.append(f"{topic}: duplicate_of {duplicate_of} für raw_id {raw_id}")
    missing = [(key, list(q)) for key, q in expected.items() if q]
    problems += [f"nicht angekommen: {topic} {p[:60]!r} {q}" for (topic, p), q in missing]
    assert not problems, "\n".join(problems[:30])
