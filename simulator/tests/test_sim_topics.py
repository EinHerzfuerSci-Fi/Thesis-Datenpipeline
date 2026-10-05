"""Topics des Simulators gegen architecture.md §4.1 und, falls installiert, datenspec."""

import pytest

from picosim import topics

DEV = "0123456789abcdef"


@pytest.mark.parametrize(
    ("topic", "name"),
    [
        (f"thesis/{DEV}/data", "data"),
        (f"thesis/{DEV}/alert/temp_high", "alert"),
        (f"thesis/{DEV}/cmd", "cmd"),
        ("thesis/all/cmd", "cmd_all"),
        (f"thesis/{DEV}/cmd/ack", "ack"),
        ("thesis/laptop/tag", "tag"),
        ("thesis/other", None),
    ],
)
def test_kind_of(topic: str, name: str | None) -> None:
    assert topics.kind_of(topic) == name


def test_topics_match_datenspec() -> None:
    spec = pytest.importorskip("datenspec.topics")
    expected = {t.name: (t.template, t.retain, t.qos) for t in spec.TOPICS}
    actual = {
        name: (template, name in topics.RETAINED, topics.QOS)
        for name, template in topics.TEMPLATES.items()
    }
    assert actual == expected
