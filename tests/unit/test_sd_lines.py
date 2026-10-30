"""Zeilen einer SD-Datei (ADR 0012, D2): Trennen, Leerzeilen, NUL-Blöcke, UTF-8."""

import io

import pytest

from pipeline.sd_import.lines import Line, LineCount, count_lines, iter_lines, split_lines


def lines(data: bytes, **kwargs) -> list[Line]:
    return list(iter_lines(io.BytesIO(data), **kwargs))


def test_trennen_und_nummerieren():
    got = lines(b'{"a":1}\n{"a":2}\n')
    assert [(line.line_no, line.text) for line in got] == [(1, '{"a":1}'), (2, '{"a":2}')]
    assert all(line.decode_note is None for line in got)
    assert got[0].raw == b'{"a":1}'


def test_rest_ohne_zeilenumbruch_ist_letzte_zeile():
    got = lines(b"a\nb")
    assert [(line.line_no, line.text) for line in got] == [(1, "a"), (2, "b")]


def test_zeilenumbruch_am_ende_eroeffnet_keine_zeile():
    assert count_lines(io.BytesIO(b"a\n")) == LineCount(1, 1, 0, 0)
    assert count_lines(io.BytesIO(b"a\n\n")) == LineCount(1, 1, 1, 0)


@pytest.mark.parametrize("data", [b"", b"\n", b"\n\n", b"  \n\t\n", b"\r\n", b"\x00\x00"])
def test_leer(data: bytes):
    assert lines(data) == []
    assert count_lines(io.BytesIO(data)).lines == 0
    assert count_lines(io.BytesIO(data)).lines_total == 0


def test_leerzeilen_lassen_luecken_in_line_no():
    got = lines(b"a\n\n   \nb\n")
    assert [line.line_no for line in got] == [1, 4]
    assert count_lines(io.BytesIO(b"a\n\n   \nb\n")) == LineCount(4, 2, 2, 0)


def test_lines_total_ist_letzte_angelandete_zeile():
    # Leerzeilen am Ende zählen nicht in lines_total (ADR 0012, D2).
    assert count_lines(io.BytesIO(b"a\nb\n\n\n")).lines_total == 2


def test_nul_block_als_eigene_zeile_wird_uebersprungen():
    data = b'{"a":1}\n' + b"\x00" * 512
    got = lines(data)
    assert [line.line_no for line in got] == [1]
    assert count_lines(io.BytesIO(data)) == LineCount(1, 1, 1, 0)


def test_nul_block_an_der_letzten_zeile_bleibt_mit_vermerk():
    got = lines(b'{"a":1}\n{"a":' + b"\x00" * 4)
    assert got[1].text == '{"a":'
    assert got[1].decode_note == "4 NUL-Bytes entfernt"
    assert got[1].raw == b'{"a":' + b"\x00" * 4


def test_crlf_bleibt_im_text():
    got = lines(b"a\r\nb\r\n")
    assert [line.text for line in got] == ["a\r", "b\r"]


def test_ungueltiges_utf8_wird_ersetzt():
    got = lines(b"a\xff\xfeb\n")
    assert got[0].text == "a��b"
    assert "ungültige UTF-8-Folgen" in (got[0].decode_note or "")
    assert count_lines(io.BytesIO(b"a\xff\n")).decode_notes == 1


def test_blockweise_lesen_trennt_zeilen_ueber_blockgrenzen():
    data = b"".join(b"%d%s\n" % (i, b"x" * 30) for i in range(100))
    assert list(split_lines(io.BytesIO(data), block_size=7)) == data.split(b"\n")[:-1]
    assert [line.line_no for line in lines(data, block_size=7)] == list(range(1, 101))
