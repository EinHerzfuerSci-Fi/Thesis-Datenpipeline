"""Bytes einer Nachricht bzw. SD-Zeile als Text für ``raw_messages.payload``.

``payload`` ist ``text``: PostgreSQL speichert weder NUL-Bytes noch ungültiges UTF-8.
NUL-Bytes werden entfernt, ungültige UTF-8-Folgen durch U+FFFD ersetzt; ``note``
beschreibt, was verändert wurde (``raw_messages.decode_note``, ADR 0003, C3). Ohne
Änderung ist ``note`` ``None`` und der Text byte-genau das Original.
"""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Decoded:
    text: str
    note: str | None


def decode_payload(raw: bytes) -> Decoded:
    nul = raw.count(0)
    if nul:
        raw = raw.replace(b"\x00", b"")
    text, replaced = _decode_utf8(raw)

    changes = []
    if nul:
        changes.append(f"{nul} NUL-Bytes entfernt")
    if replaced:
        changes.append(f"{replaced} ungültige UTF-8-Folgen durch U+FFFD ersetzt")
    return Decoded(text, "; ".join(changes) or None)


def _decode_utf8(raw: bytes) -> tuple[str, int]:
    """UTF-8 dekodieren; jede ungültige Folge wird ein U+FFFD. Liefert Text und Anzahl."""
    try:
        return raw.decode("utf-8"), 0
    except UnicodeDecodeError:
        pass
    parts: list[str] = []
    replaced = 0
    pos = 0
    while True:
        try:
            parts.append(raw[pos:].decode("utf-8"))
            break
        except UnicodeDecodeError as exc:
            parts.append(raw[pos : pos + exc.start].decode("utf-8"))
            parts.append("�")
            replaced += 1
            pos += exc.end
    return "".join(parts), replaced


def join_notes(*notes: str | None) -> str | None:
    """Mehrere Vermerke zu einem; ``None``, wenn keiner da ist."""
    present = [n for n in notes if n]
    return "; ".join(present) or None
