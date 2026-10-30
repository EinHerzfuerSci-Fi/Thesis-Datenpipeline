"""Manifest von picosim gegen die Rohdaten-DB (plan-simulator.md 7, Schritt 4).

Gehört zu den Tests, nicht zu ``picosim``, weil es das DB-Schema kennt. Zugeordnet wird
über ``(topic, payload)``: Nachrichten desselben Senders kommen in Sendereihenfolge an
(QoS 1, ein Client je Pico), gleiche Bytes also in der Reihenfolge ihrer Erwartungen.
"""

import hashlib
from collections import defaultdict, deque
from pathlib import Path

from containers import RawDb

from picosim.bus import Sent
from picosim.faults import DUPLICATE, OK, Expect
from picosim.manifest import Manifest
from picosim.sd import SdFile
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


# SD-Karte (ADR 0012, F)

SUPERSEDED = Expect("superseded")

_SD_ROWS = (
    "SELECT m.line_no, m.payload, m.decode_note, p.result, p.error_stage, p.error_code"
    " FROM raw_messages m JOIN raw_processing p"
    " ON p.raw_id = m.id AND p.ts_received = m.ts_received"
    " WHERE m.import_id = %s ORDER BY m.line_no"
)
_IMPORT = "SELECT import_id, status, lines_total FROM imports WHERE file_hash = %s"


def sd_expectations(
    manifest: Manifest, sd_file: SdFile, *, mqtt_delivered: bool
) -> list[tuple[int, Expect, bool]]:
    """``(line_no, erwartetes Ergebnis, decode_note nötig)`` je Zeile einer SD-Datei.

    Kopien erkennt der ``processor`` nur innerhalb derselben Quelle (P7); eine SD-Zeile,
    deren Datensatz schon per MQTT ankam, ist deshalb ``ok``, nur ``info`` und Start/Ende
    einer Messreihe aus der zweiten Quelle sind ``superseded`` (ADR 0003 C1). Das gilt mit
    ``mqtt_delivered`` (das Szenario lief über einen Broker in dieselbe DB); ohne Broker
    füllt ``MemoryBus`` ``sent`` ebenfalls, in der DB ist davon aber nichts.
    """
    via_mqtt = (
        {s.payload for s in manifest.sent if s.expect.result in {"ok", "superseded"}}
        if mqtt_delivered
        else set()
    )
    result = []
    for line in sd_file.lines:
        expect = line.expect
        record = line.record or {}
        fills = record.get("k") == "info" or (
            record.get("k") == "run" and record.get("ev") in {"start", "end"}
        )
        if expect.result == "ok" and fills and line.payload in via_mqtt:
            expect = SUPERSEDED
        result.append((line.line_no, expect, line.decode_note))
    return result


def assert_sd_matches_manifest(
    raw_db: RawDb,
    manifest: Manifest,
    sd_dir: Path,
    files: list[SdFile] | None = None,
    *,
    mqtt_delivered: bool = False,
) -> None:
    """Jede importierte SD-Datei: ``imports``-Status und ``lines_total`` wie erwartet, jede
    nicht leere Zeile genau einmal mit ihrem erwarteten Ergebnis, übersprungene fehlen."""
    problems = []
    for sd_file in files if files is not None else manifest.sd_files:
        digest = hashlib.sha256((sd_dir / sd_file.relative).read_bytes()).hexdigest()
        with raw_db.connect() as conn:
            imported = conn.execute(_IMPORT, (digest,)).fetchone()
            if imported is None:
                problems.append(f"{sd_file.relative}: nicht importiert")
                continue
            import_id, status, lines_total = imported
            rows = conn.execute(_SD_ROWS, (import_id,)).fetchall()
        name = sd_file.relative.as_posix()
        if (status, lines_total) != (sd_file.expected_status(), sd_file.lines_total):
            problems.append(
                f"{name}: imports {status}/{lines_total}, erwartet"
                f" {sd_file.expected_status()}/{sd_file.lines_total}"
            )
        expected = sd_expectations(manifest, sd_file, mqtt_delivered=mqtt_delivered)
        if [r[0] for r in rows] != [e[0] for e in expected]:
            problems.append(
                f"{name}: line_no {[r[0] for r in rows][:20]}, erwartet"
                f" {[e[0] for e in expected][:20]}"
            )
            continue
        for (line_no, payload, note, result, stage, code), (_, e, needs_note) in zip(
            rows, expected, strict=True
        ):
            if (result, stage) != (e.result, e.stage) or (
                e.code is not None and code != e.code
            ):
                problems.append(
                    f"{name}:{line_no} {payload[:40]!r}: {result}/{stage}/{code},"
                    f" erwartet {e}"
                )
            if bool(note) != needs_note:
                problems.append(f"{name}:{line_no}: decode_note {note!r}")
    assert not problems, "\n".join(problems[:30])
