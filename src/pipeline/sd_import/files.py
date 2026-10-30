"""Welche Dateien der Inbox Kandidaten sind (ADR 0012, D1) und wann eine Datei fertig
kopiert ist (B2).

Kandidat: Endung ``.jsonl``, kein versteckter Teil im Pfad relativ zur Inbox (``.*``,
darunter AppleDouble ``._name`` und ``.DS_Store``), nicht unter ``known/``, nicht mit der
Endung ``.part`` (wird gerade kopiert). Versteckte Dateien, ``known/`` und ``*.part``
werden still übergangen; jede andere Datei ist „fremd“ und bekommt einmal eine WARNING.
"""

import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

from pipeline.common.config.pipeline import (
    SD_KNOWN_DIR,
    SD_PARTIAL_SUFFIX,
    SD_STABLE_S,
    SD_SUFFIX,
)


class Kind(Enum):
    CANDIDATE = "candidate"
    IGNORED = "ignored"
    """Versteckt, unter ``known/`` oder noch in Kopie (``*.part``): still übergehen."""
    FOREIGN = "foreign"
    """Andere Endung: WARNING einmal je Datei und Prozesslauf, liegen lassen."""


def classify(
    path: Path, root: Path | None = None, *, known_dir: str = SD_KNOWN_DIR
) -> Kind:
    """Einordnung einer Datei; ``root`` ist die Inbox (für ``known/`` und versteckte
    Ordner). Ohne ``root`` zählt nur der Dateiname."""
    parts = path.relative_to(root).parts if root is not None else (path.name,)
    if any(part.startswith(".") for part in parts):
        return Kind.IGNORED
    if root is not None and parts[0] == known_dir:
        return Kind.IGNORED
    name = path.name.lower()
    if name.endswith(SD_PARTIAL_SUFFIX):
        return Kind.IGNORED
    if name.endswith(SD_SUFFIX):
        return Kind.CANDIDATE
    return Kind.FOREIGN


def is_candidate(path: Path, root: Path | None = None) -> bool:
    return classify(path, root) is Kind.CANDIDATE


def walk(root: Path, *, known_dir: str = SD_KNOWN_DIR) -> Iterator[Path]:
    """Alle regulären Dateien unter ``root``, rekursiv und sortiert; versteckte Ordner
    und ``<root>/known/`` werden nicht betreten."""
    yield from _walk(root, root / known_dir)


def _walk(directory: Path, known: Path) -> Iterator[Path]:
    for entry in sorted(directory.iterdir()):
        if entry.name.startswith(".") or entry == known:
            continue
        if entry.is_dir():
            yield from _walk(entry, known)
        elif entry.is_file():
            yield entry


@dataclass(frozen=True, slots=True)
class _Seen:
    size: int
    mtime_ns: int
    since: float


class Stability:
    """Merkt sich Größe und mtime je Pfad; ``ready`` erst, wenn beide ``stable_s`` lang
    gleich geblieben sind.

    Bewusst ohne Abkürzung über das Alter der mtime: Der Finder und ``cp -p`` übernehmen
    die mtime von der Karte, eine halb kopierte Datei sähe damit alt aus.
    """

    def __init__(
        self, stable_s: float = SD_STABLE_S, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._stable_s = stable_s
        self._clock = clock
        self._seen: dict[Path, _Seen] = {}

    def ready(self, path: Path) -> bool:
        """``True``, wenn die Datei seit ``stable_s`` unverändert ist. ``OSError``, wenn
        sie nicht mehr da ist."""
        st = path.stat()
        now = self._clock()
        seen = self._seen.get(path)
        if seen is None or (seen.size, seen.mtime_ns) != (st.st_size, st.st_mtime_ns):
            self._seen[path] = _Seen(st.st_size, st.st_mtime_ns, now)
            return False
        return now - seen.since >= self._stable_s

    def forget(self, path: Path) -> None:
        self._seen.pop(path, None)
