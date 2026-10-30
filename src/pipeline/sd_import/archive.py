"""Archiv der Originaldateien (ADR 0012, C1, C3).

``copy_hashing()`` kopiert die Quelle in eine temporäre Datei unter ``<archiv>/.tmp/``
und berechnet dabei SHA-256; die Daten werden mit fsync gesichert. ``Staged.commit()``
benennt sie atomar nach ``<YYYY-MM-DD>/<Hash-Präfix>_<Originalname>`` um und setzt
``0444``; liegt dort schon eine Datei mit gleichem Inhalt (früherer Versuch), wird sie
wiederverwendet. ``Staged.discard()`` löscht die temporäre Datei (bekannter Hash).

Fehler beim Lesen der Quelle sind ``UnreadableSource``, Fehler im Archiv ``ArchiveError``;
beide tragen den ``OSError`` als Ursache.
"""

import hashlib
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from pipeline.common.config.pipeline import SD_HASH_PREFIX_LEN, SD_READ_BLOCK_B

TMP_DIR = ".tmp"
ARCHIVE_MODE = 0o444


class UnreadableSource(Exception):
    """Die Quelle lässt sich nicht lesen (I/O-Fehler, Rechte)."""


class ArchiveError(Exception):
    """Schreiben, Umbenennen oder Rechte setzen im Archiv gescheitert."""


class ArchiveConflict(ArchiveError):
    """Am Zielpfad liegt schon eine Datei mit anderem Inhalt."""


def archive_path(
    imported_at: datetime, digest: str, name: str, *, prefix_len: int = SD_HASH_PREFIX_LEN
) -> Path:
    """Relativer Pfad im Archiv: Importdatum (UTC), Hash-Präfix, Originalname."""
    day = imported_at.astimezone(UTC).strftime("%Y-%m-%d")
    return Path(day) / f"{digest[:prefix_len]}_{name}"


def hash_file(path: Path, *, block_size: int = SD_READ_BLOCK_B) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fp:
        while block := fp.read(block_size):
            digest.update(block)
    return digest.hexdigest()


@dataclass(frozen=True, slots=True)
class Staged:
    """Kopie im Archiv, noch unter ``.tmp/``; Hash und Größe stehen fest."""

    tmp: Path
    digest: str
    size: int
    archive_root: Path

    def commit(self, relative: Path) -> Path:
        """Atomar an den endgültigen Pfad; liefert den absoluten Pfad.

        Eine vorhandene Datei mit gleichem Hash wird wiederverwendet, eine mit anderem
        Inhalt ist ein ``ArchiveConflict`` (die temporäre Datei wird in beiden Fällen
        gelöscht).
        """
        target = self.archive_root / relative
        try:
            if target.exists():
                existing = hash_file(target)
                self.discard()
                if existing != self.digest:
                    msg = f"{target} existiert mit anderem Inhalt"
                    raise ArchiveConflict(msg)
                return target
            target.parent.mkdir(parents=True, exist_ok=True)
            self.tmp.chmod(ARCHIVE_MODE)
            self.tmp.replace(target)
            _fsync_dir(target.parent)
        except OSError as exc:
            self.discard()
            raise ArchiveError(str(exc)) from exc
        return target

    def discard(self) -> None:
        self.tmp.unlink(missing_ok=True)


def copy_hashing(
    source: Path, archive_root: Path, *, block_size: int = SD_READ_BLOCK_B
) -> Staged:
    """Quelle einmal lesen: nach ``<archiv>/.tmp/<uuid>`` kopieren, hashen, fsync."""
    tmp_dir = archive_root / TMP_DIR
    tmp = tmp_dir / uuid4().hex
    digest = hashlib.sha256()
    size = 0
    try:
        src = source.open("rb")
    except OSError as exc:
        raise UnreadableSource(str(exc)) from exc
    with src:
        try:
            tmp_dir.mkdir(parents=True, exist_ok=True)
            out = tmp.open("wb")
        except OSError as exc:
            raise ArchiveError(str(exc)) from exc
        try:
            with out:
                while True:
                    try:
                        block = src.read(block_size)
                    except OSError as exc:
                        raise UnreadableSource(str(exc)) from exc
                    if not block:
                        break
                    try:
                        out.write(block)
                    except OSError as exc:
                        raise ArchiveError(str(exc)) from exc
                    digest.update(block)
                    size += len(block)
                try:
                    out.flush()
                    os.fsync(out.fileno())
                except OSError as exc:
                    raise ArchiveError(str(exc)) from exc
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
    return Staged(tmp, digest.hexdigest(), size, archive_root)


def clean_tmp(archive_root: Path) -> int:
    """Reste abgebrochener Kopien unter ``.tmp/`` löschen (Start des Dienstes); Anzahl."""
    tmp_dir = archive_root / TMP_DIR
    tmp_dir.mkdir(parents=True, exist_ok=True)
    removed = 0
    for entry in tmp_dir.iterdir():
        if entry.is_file():
            entry.unlink()
            removed += 1
    return removed


def _fsync_dir(directory: Path) -> None:
    """Das Umbenennen dauerhaft machen; nicht auf jedem Dateisystem möglich (Bind-Mounts)."""
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)
