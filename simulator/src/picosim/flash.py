"""Flash-Speicher eines Picos: Zähler für Boots und Messreihen.

Mit ``state_dir`` überleben die Zähler den Prozess. Das ist nötig, sobald der Simulator
mehrmals gegen dieselbe Datenbank läuft: Mit gleichen ``dev``, ``boot`` und ``seq``
wären die Nachrichten sonst Duplikate bzw. Konflikte (ADR 0003, C1).
"""

import json
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import IO


@dataclass
class Flash:
    path: Path | None = None
    next_boot: int = 0
    next_run: int = 0

    @classmethod
    def load(cls, state_dir: Path | None, dev: str) -> Flash:
        if state_dir is None:
            return cls()
        path = state_dir / f"{dev}.json"
        if not path.exists():
            return cls(path)
        data = json.loads(path.read_text(encoding="utf-8"))
        return cls(path, next_boot=data["next_boot"], next_run=data["next_run"])

    def take_boot(self) -> int:
        boot, self.next_boot = self.next_boot, self.next_boot + 1
        self._save()
        return boot

    def take_run(self) -> int:
        run, self.next_run = self.next_run, self.next_run + 1
        self._save()
        return run

    def _save(self) -> None:
        if self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        data = {"next_boot": self.next_boot, "next_run": self.next_run}
        self.path.write_text(json.dumps(data) + "\n", encoding="utf-8")


def lock_state_dir(state_dir: Path) -> IO[str]:
    """Sperrt ``state_dir`` für diesen Prozess; die Sperre hält, solange die Datei offen ist.

    Zwei Prozesse mit denselben Picos hätten dieselben Client-IDs und würden sich am
    Broker gegenseitig trennen; außerdem zählten beide dieselben Boots.
    """
    state_dir.mkdir(parents=True, exist_ok=True)
    handle = (state_dir / ".lock").open("w", encoding="utf-8")
    try:
        _lock(handle)
    except OSError:
        handle.close()
        msg = (
            f"{state_dir} wird schon von einem anderen picosim benutzt; "
            "anderes --state-dir und anderen --seed wählen"
        )
        raise RuntimeError(msg) from None
    return handle


def _lock(handle: IO[str]) -> None:
    """Exklusive Sperre ohne Warten; ``OSError``, wenn ein anderer Prozess sie hält."""
    if sys.platform == "win32":
        import msvcrt

        handle.write(" ")
        handle.flush()
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
    else:
        import fcntl

        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
