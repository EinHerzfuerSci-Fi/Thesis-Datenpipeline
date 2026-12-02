"""Sessions der Rohdaten-DB: Titel finden und ihre Aufnahmen als DataFrame laden."""

from collections.abc import Iterable
from datetime import date, datetime, time, timedelta
from functools import partial
from typing import Annotated, Self

import pandas as pd
import psycopg
from pydantic import (
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    model_validator,
)

# Eine Zeile je (Run, Zyklus, Aufnahme); liegt eine Aufnahme über MQTT und SD vor, gewinnt
# die SD-Kopie. Der Gerätename steht am Boot, also gilt der Name zum Zeitpunkt des Runs.
_CAPTURES_SQL = """
SELECT DISTINCT ON (c.device_id, c.run_id, c.seq, c.capture_idx)
       s.title, s.variety, s.session_id, b.device_name, c.device_id, c.run_id,
       r.profile, r.gain_mode, c.seq, c.capture_idx, c.ill, c.gated,
       c.led_nir, c.led_blue, c.led_vis, c.ts_device,
       c.gain, c.atime, c.astep, c.sat,
       c.f1, c.f2, c.f3, c.f4, c.f5, c.f6, c.f7, c.f8, c.fz, c.fy, c.fxl, c.nir, c.vis
FROM sessions s
JOIN runs r USING (session_id)
JOIN boots b ON b.device_id = r.device_id AND b.boot_id = r.boot_id
JOIN tcs_captures c ON c.device_id = r.device_id AND c.run_id = r.run_id
WHERE s.title = ANY(%(titles)s)
  AND (%(devices)s::text[] IS NULL OR b.device_name = ANY(%(devices)s))
  AND (%(start)s::timestamptz IS NULL OR s.created_at >= %(start)s)
  AND (%(end)s::timestamptz IS NULL OR s.created_at < %(end)s)
ORDER BY c.device_id, c.run_id, c.seq, c.capture_idx, (c.source = 'sd') DESC
"""

_KNOWN_TITLES_SQL = "SELECT DISTINCT title FROM sessions WHERE title = ANY(%(titles)s)"

_TITLES_SQL = """
SELECT title
FROM sessions
WHERE NOT is_placeholder
  AND (%(start)s::timestamptz IS NULL OR created_at >= %(start)s)
  AND (%(end)s::timestamptz IS NULL OR created_at < %(end)s)
GROUP BY title
ORDER BY min(created_at)
"""

type Day = date | datetime | str


def _as_tuple(values: object) -> object:
    # ("c1_nir") ist in Python kein Tupel, sondern ein str: nicht in Buchstaben zerlegen
    return (values,) if isinstance(values, str) else values


def _bound(value: object, *, end_of_range: bool) -> object:
    """Grenze des Zeitraums als Zeitpunkt mit Zeitzone; ein Datum als Ende meint den
    Beginn des Folgetags, damit der genannte Tag ganz dazugehört.

    Andere Typen bleiben unverändert und scheitern danach an der Feldprüfung.
    """
    if isinstance(value, str):
        # Nur "JJJJ-MM-TT" ist ein Datum, alles Längere ein Zeitpunkt
        is_day = len(value) == len("2026-11-20")
        value = date.fromisoformat(value) if is_day else datetime.fromisoformat(value)
    if isinstance(value, date) and not isinstance(value, datetime):
        value = datetime.combine(value + timedelta(days=end_of_range), time.min)
    return value.astimezone() if isinstance(value, datetime) else value


Names = Annotated[
    tuple[Annotated[str, Field(min_length=1)], ...],
    Field(min_length=1),
    BeforeValidator(_as_tuple),
]

# strict: Nach ``_bound`` ist nur noch ein datetime gültig; sonst läse pydantic eine Zahl
# wie 20261120 als Unix-Zeit.
Start = Annotated[
    AwareDatetime,
    Field(strict=True),
    BeforeValidator(partial(_bound, end_of_range=False)),
]
End = Annotated[
    AwareDatetime,
    Field(strict=True),
    BeforeValidator(partial(_bound, end_of_range=True)),
]


class Timeframe(BaseModel):
    """Geprüfter Zeitraum für ``sessions.created_at``; ``start`` inklusive, ``end``
    exklusiv, ``None`` lässt die Seite offen."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    start: Start | None = None
    end: End | None = None

    @model_validator(mode="after")
    def _start_before_end(self) -> Self:
        if self.start is not None and self.end is not None and self.start >= self.end:
            msg = f"Zeitraum ist leer: {self.start} bis {self.end}"
            raise ValueError(msg)
        return self


class SessionQuery(Timeframe):
    """Geprüfte Eingaben von ``load_sessions``."""

    titles: Names
    devices: Names | None = None


def session_titles(
    conn: psycopg.Connection,
    created: tuple[Day | None, Day | None] | None = None,
) -> tuple[str, ...]:
    """Titel aller Sessions, die im Zeitraum ``created`` angelegt wurden, als Tupel für
    ``load_sessions``; ohne Zeitraum alle Titel.

    Der Zeitraum gilt wie bei ``load_sessions``. Jeder Titel kommt einmal, auch wenn
    mehrere Sessions ihn tragen, in der Reihenfolge der ersten Anlage. Platzhalter
    haben noch keinen Titel und fehlen.
    """
    start, end = created or (None, None)
    frame = Timeframe(start=start, end=end)
    with conn.cursor() as cur:
        cur.execute(_TITLES_SQL, {"start": frame.start, "end": frame.end})
        return tuple(row[0] for row in cur.fetchall())


def load_sessions(
    conn: psycopg.Connection,
    titles: Iterable[str],
    *,
    device: str | Iterable[str] | None = None,
    created: tuple[Day | None, Day | None] | None = None,
) -> pd.DataFrame:
    """Alle Aufnahmen der Sessions mit den Titeln ``titles``, eine Zeile je Aufnahme.

    ``device`` schränkt auf einen oder mehrere Gerätenamen ein (z. B. ``"Measure1"``);
    ohne Angabe kommen alle Geräte. Tragen mehrere Sessions denselben Titel, kommen alle;
    ``session_id`` hält sie auseinander.

    ``created`` ist ein Zeitraum ``(von, bis)`` für den Anlagezeitpunkt der Session
    (``sessions.created_at``), z. B. ``("2026-11-20", "2026-11-21")``; ``None`` lässt
    eine Seite offen. Ein Datum als ``bis`` schließt den ganzen Tag ein, ein Zeitpunkt
    ist exklusiv. Angaben ohne Zeitzone gelten in der lokalen Zeit des Rechners.

    Ungültige Eingaben (keine Titel, leere Namen, kein lesbares Datum, ``von`` nach
    ``bis``) meldet ``SessionQuery`` als ``pydantic.ValidationError``, bevor die DB
    gefragt wird. Ein Titel, den es in der DB nicht gibt, ist ein ``ValueError``
    (Tippfehler sollen nicht still zu fehlenden Daten führen). Ein Titel ohne Aufnahmen
    des gewählten Geräts ist dagegen kein Fehler.
    """
    start, end = created or (None, None)
    query = SessionQuery(titles=titles, devices=device, start=start, end=end)
    # psycopg schickt nur Listen als Postgres-Array, Tupel wären ein Record
    params = {
        "titles": list(query.titles),
        "devices": None if query.devices is None else list(query.devices),
        "start": query.start,
        "end": query.end,
    }

    with conn.cursor() as cur:
        cur.execute(_KNOWN_TITLES_SQL, params)
        known = {row[0] for row in cur.fetchall()}
        if unknown := [t for t in query.titles if t not in known]:
            msg = f"Keine Session mit Titel: {', '.join(unknown)}"
            raise ValueError(msg)

        cur.execute(_CAPTURES_SQL, params)
        columns = [c.name for c in cur.description or ()]
        return pd.DataFrame(cur.fetchall(), columns=columns)
