"""Namen und Aufräumen der DB-Dumps im Dump-Ordner (docs/adr/0008-backup.md, D).

Genutzt von ``tools/dev.py backup``. Ein Dump heißt ``<dienst>-<UTC-Zeitstempel>.dump``;
der Zeitstempel hat feste Breite, daher sortieren die Namen chronologisch.
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

SUFFIX = ".dump"
# Zwischendatei, bis der Dump vollständig ist; borgmatic schließt *.tmp aus.
TMP_SUFFIX = ".tmp"
STAMP_FORMAT = "%Y%m%dT%H%M%SZ"


def dump_name(service: str, at: datetime) -> str:
    """Dateiname des Dumps eines Compose-Dienstes zum Zeitpunkt ``at``."""
    return f"{service}-{at.astimezone(UTC).strftime(STAMP_FORMAT)}{SUFFIX}"


def tmp_path(final: Path, pid: int) -> Path:
    """Zwischendatei je Prozess: zwei gleichzeitige Läufe (lokal und USB) stören sich nicht."""
    return final.with_name(f"{final.name}.{pid}{TMP_SUFFIX}")


def service_dumps(folder: Path, service: str) -> list[Path]:
    """Dumps eines Dienstes, älteste zuerst.

    Der Zeitstempel beginnt mit einer Ziffer; so trifft "db-raw" nicht "db-raw-x-…".
    """
    return sorted(
        path
        for path in folder.glob(f"{service}-[0-9]*{SUFFIX}")
        if path.name[len(service) + 1 : -len(SUFFIX)].isalnum()
    )


def prune_dumps(folder: Path, services: tuple[str, ...], keep: int) -> list[Path]:
    """Je Dienst nur die neuesten ``keep`` Dumps behalten; gibt die gelöschten zurück."""
    if keep < 1:
        msg = "keep muss mindestens 1 sein"
        raise ValueError(msg)
    removed: list[Path] = []
    for service in services:
        for path in service_dumps(folder, service)[:-keep]:
            path.unlink()
            removed.append(path)
    return removed


def prune_stale_tmp(folder: Path, now: datetime, max_age: timedelta) -> list[Path]:
    """Zwischendateien abgebrochener Läufe löschen, die älter als ``max_age`` sind.

    Jüngere bleiben liegen: Sie können zu einem gerade laufenden Dump gehören.
    """
    removed: list[Path] = []
    for path in folder.glob(f"*{SUFFIX}.*{TMP_SUFFIX}"):
        mtime = datetime.fromtimestamp(path.stat().st_mtime, UTC)
        if now - mtime > max_age:
            path.unlink()
            removed.append(path)
    return removed


def latest_dump(folder: Path, service: str) -> Path | None:
    """Neuester Dump eines Dienstes im Ordner, ``None`` ohne Dump."""
    dumps = service_dumps(folder, service)
    return dumps[-1] if dumps else None


@dataclass(frozen=True)
class TableCheck:
    """Zeilen einer Tabelle im wiederhergestellten Dump und live (``None``: fehlt dort)."""

    name: str
    restored: int | None
    live: int | None

    @property
    def problem(self) -> str | None:
        """Harter Fehler des Wiederherstellungstests, sonst ``None``.

        Abweichende Zahlen allein sind keiner: Seit dem Dump kommen Daten hinzu, und
        ``rebuild-raw`` leert und füllt die abgeleiteten Tabellen neu.
        """
        if self.live is None:
            return None
        if self.restored is None:
            return "fehlt im Dump"
        if self.restored == 0 and self.live > 0:
            return "leer im Dump, live gefüllt"
        return None

    @property
    def differs(self) -> bool:
        return self.live is not None and self.restored != self.live


def compare_counts(
    restored: dict[str, int], live: dict[str, int] | None
) -> list[TableCheck]:
    """Zeilenzahlen je Tabelle gegenüberstellen; ``live=None``: DB läuft nicht."""
    names = sorted(restored.keys() | (live or {}).keys())
    return [
        TableCheck(name, restored.get(name), None if live is None else live.get(name))
        for name in names
    ]


def snapshot_mismatches(expected: dict[str, int], restored: dict[str, int]) -> list[str]:
    """Abweichungen der Zeilen je Tabelle zwischen ``snapshot.json`` und eingespielter DB.

    Anders als beim Wiederherstellungstest zählt hier jede Abweichung: Zwischen
    ``pg_restore`` und der Prüfung schreibt kein Dienst (die Rollen haben noch kein
    Passwort), also muss die DB genau dem Snapshot entsprechen.
    """
    problems: list[str] = []
    for name in sorted(expected.keys() | restored.keys()):
        want, got = expected.get(name), restored.get(name)
        if want is None:
            problems.append(f"{name}: nicht im Snapshot, eingespielt {got}")
        elif got is None:
            problems.append(f"{name}: fehlt nach dem Einspielen (Snapshot {want})")
        elif want != got:
            problems.append(f"{name}: Snapshot {want}, eingespielt {got}")
    return problems
