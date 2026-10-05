import pytest

from pipeline.common.decode import decode_payload, join_notes


def test_gueltiges_utf8_unveraendert():
    raw = '{"k":"log","msg":"Grüße ✓"}'.encode()
    decoded = decode_payload(raw)
    assert decoded.text == raw.decode()
    assert decoded.note is None


def test_klartext_und_leer():
    assert decode_payload(b"online").text == "online"
    assert decode_payload(b"").text == ""
    assert decode_payload(b"").note is None


@pytest.mark.parametrize(
    ("raw", "text", "nul"),
    [
        (b'{"a":1}\x00\x00\x00', '{"a":1}', 3),
        (b'{"a":\x001}', '{"a":1}', 1),
    ],
)
def test_nul_bytes_entfernt(raw, text, nul):
    decoded = decode_payload(raw)
    assert decoded.text == text
    assert decoded.note == f"{nul} NUL-Bytes entfernt"


def test_ungueltiges_utf8_ersetzt():
    decoded = decode_payload(b"ab\xffc\xc3(d")
    assert decoded.text == "ab�c�(d"
    assert decoded.note == "2 ungültige UTF-8-Folgen durch U+FFFD ersetzt"


def test_echtes_ersatzzeichen_zaehlt_nicht():
    decoded = decode_payload("x�".encode() + b"\xff")
    assert decoded.text == "x��"
    assert decoded.note == "1 ungültige UTF-8-Folgen durch U+FFFD ersetzt"


def test_beides():
    decoded = decode_payload(b"\xfe{\x00}")
    assert decoded.text == "�{}"
    assert decoded.note == (
        "1 NUL-Bytes entfernt; 1 ungültige UTF-8-Folgen durch U+FFFD ersetzt"
    )
    # Was PostgreSQL in text nicht speichern kann, ist weg.
    assert "\x00" not in decoded.text
    decoded.text.encode("utf-8")


def test_join_notes():
    assert join_notes(None, None) is None
    assert join_notes("a", None, "b") == "a; b"
