"""Die Inbox ``data/sd_inbox/`` (ADR 0012, B1, B2, C2; plan-sd-import.md 4.2).

Neue Dateien melden watchdog-Ereignisse **und** ein Scan in festem Abstand; beide legen
den Pfad in eine Warteliste, in der jeder Pfad höchstens einmal steht. Der Worker des
Dienstes nimmt fällige Pfade heraus (``next``), prüft den Stillstand und importiert. Nach
dem Ergebnis räumt ``finish`` auf: ``landed``/``failed`` löschen (das Original liegt im
Archiv), ``known`` nach ``known/<relativer Pfad>`` verschieben.
"""

import logging
import os
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from watchdog.events import FileSystemEvent, FileSystemEventHandler
from watchdog.observers import Observer

from pipeline.common.config.pipeline import SD_KNOWN_DIR
from pipeline.sd_import import metrics
from pipeline.sd_import.core import ImportResult
from pipeline.sd_import.files import Kind, classify, walk

log = logging.getLogger(__name__)


class Inbox:
    def __init__(
        self,
        root: Path,
        *,
        known_dir: str = SD_KNOWN_DIR,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.root = root
        self.known = root / known_dir
        self._clock = clock
        self._due: dict[Path, float] = {}
        self._cv = threading.Condition()
        self._warned: set[Path] = set()
        self._observer: Any = None

    def prepare(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        self.known.mkdir(exist_ok=True)

    # Warteliste

    def enqueue(self, path: Path, delay_s: float = 0.0) -> None:
        """Pfad vormerken; steht er schon drin, gilt der frühere Zeitpunkt."""
        due = self._clock() + delay_s
        with self._cv:
            current = self._due.get(path)
            if current is None or due < current:
                self._due[path] = due
            self._cv.notify()

    def next(self, timeout_s: float) -> Path | None:
        """Den fälligsten Pfad herausnehmen; ``None`` nach ``timeout_s`` ohne fälligen."""
        deadline = self._clock() + timeout_s
        with self._cv:
            while True:
                now = self._clock()
                if self._due:
                    path, due = min(self._due.items(), key=lambda item: item[1])
                    if due <= now:
                        del self._due[path]
                        return path
                    wait = min(due, deadline) - now
                else:
                    wait = deadline - now
                if wait <= 0:
                    return None
                self._cv.wait(wait)

    def pending(self) -> int:
        with self._cv:
            return len(self._due)

    # Scan und Ereignisse

    def scan(self) -> int:
        """Alle Kandidaten in die Warteliste; fremde Dateien einmal je Lauf melden.
        Liefert die Anzahl der Kandidaten und setzt ``pipeline_sd_inbox_files``."""
        candidates = 0
        for path in walk(self.root):
            match classify(path, self.root):
                case Kind.CANDIDATE:
                    candidates += 1
                    self.enqueue(path)
                case Kind.FOREIGN:
                    if path not in self._warned:
                        self._warned.add(path)
                        log.warning(
                            "Andere Datei in der Inbox, bleibt liegen",
                            extra={"file_name": path.name, "path": str(path)},
                        )
                case Kind.IGNORED:
                    pass
        metrics.INBOX_FILES.set(candidates)
        return candidates

    def start_events(self) -> None:
        """watchdog-Observer starten; Ereignisse legen Kandidaten in die Warteliste."""
        handler = _Handler(self)
        self._observer = Observer()
        self._observer.schedule(handler, str(self.root), recursive=True)
        self._observer.daemon = True
        self._observer.start()

    def stop_events(self) -> None:
        if self._observer is not None:
            self._observer.stop()
            self._observer.join(timeout=5)
            self._observer = None

    def on_event_path(self, raw: str | bytes) -> None:
        path = Path(os.fsdecode(raw))
        try:
            kind = classify(path, self.root)
        except ValueError:
            return
        if kind is Kind.CANDIDATE:
            self.enqueue(path)

    # Nach dem Import

    def finish(self, path: Path, result: ImportResult) -> None:
        if result.status == "known":
            target = self._known_target(path)
            target.parent.mkdir(parents=True, exist_ok=True)
            path.replace(target)
            log.info(
                "Datei bekannt, nach known/ verschoben",
                extra={
                    "file_name": path.name,
                    "import_id": result.import_id,
                    "moved_to": str(target.relative_to(self.root)),
                },
            )
        else:
            path.unlink(missing_ok=True)

    def _known_target(self, path: Path) -> Path:
        try:
            relative = path.relative_to(self.root)
        except ValueError:
            relative = Path(path.name)
        target = self.known / relative
        n = 1
        while target.exists():
            target = self.known / relative.with_name(
                f"{relative.stem}-{n}{relative.suffix}"
            )
            n += 1
        return target


class _Handler(FileSystemEventHandler):
    def __init__(self, inbox: Inbox) -> None:
        self._inbox = inbox

    def on_created(self, event: FileSystemEvent) -> None:
        if not event.is_directory:
            self._inbox.on_event_path(event.src_path)

    def on_modified(self, event: FileSystemEvent) -> None:
        if not event.is_directory:
            self._inbox.on_event_path(event.src_path)

    def on_moved(self, event: FileSystemEvent) -> None:
        if not event.is_directory:
            self._inbox.on_event_path(event.dest_path)

    def on_closed(self, event: FileSystemEvent) -> None:
        if not event.is_directory:
            self._inbox.on_event_path(event.src_path)
