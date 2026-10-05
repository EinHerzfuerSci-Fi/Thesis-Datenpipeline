"""Uhren: Simulationszeit (die „wahre“ Zeit) und die Uhr eines Picos.

Die Pico-Uhr folgt ``architecture.md`` §4.2: ``up`` läuft mit dem Quarz des Picos (Drift
in ppm), nach einer NTP-Synchronisation gilt ``Wall-Clock = up + C`` mit festem Versatz
``C`` bis zur nächsten. ``ts`` ist ``floor(up + C)``, vorher ``null``.
"""

import math
import random
from dataclasses import dataclass, field

# Startwert der RTC des RP2 nach dem Einschalten (2021-01-01 00:00:00 UTC). Annahme für die
# Korrektur der ersten Synchronisation; die Firmware legt das endgültig fest.
UNSYNCED_RTC_EPOCH = 1_609_459_200.0


@dataclass(frozen=True)
class NtpSync:
    """Eine Synchronisation: was der Pico meldet und was wirklich galt."""

    up: float
    """``up`` bei der Synchronisation, gemeldet als ``tele.ntp.last_up``."""
    offset: float
    """Neuer Versatz ``C`` des Picos."""
    corr: float
    """Angewendete Korrektur ``C_neu - C_alt``, gemeldet als ``tele.ntp.last_corr``."""
    true_offset: float
    """Wahrer Versatz zum Zeitpunkt der Synchronisation; ``offset - true_offset`` ist der
    Fehler der Synchronisation selbst."""


@dataclass
class PicoClock:
    """Uhr eines Picos für einen Boot."""

    boot_at: float
    """Wahre Zeit des Boots (Unix-Sekunden)."""
    drift_ppm: float
    """Gangabweichung des Quarzes; positiv = Pico-Uhr läuft vor."""
    sync_jitter_s: float = 0.005
    """Standardabweichung des Fehlers einer NTP-Synchronisation."""
    syncs: list[NtpSync] = field(default_factory=list)

    @property
    def rate(self) -> float:
        return 1.0 + self.drift_ppm * 1e-6

    def up(self, t: float) -> float:
        """``up`` zur wahren Zeit ``t``, auf ms gerundet."""
        return round(max(0.0, (t - self.boot_at) * self.rate), 3)

    def true_time(self, up: float) -> float:
        """Wahre Zeit zu einem ``up``; Gegenstück zu :meth:`up`."""
        return self.boot_at + up / self.rate

    def sim_delay(self, pico_seconds: float) -> float:
        """Wahre Dauer, die der Pico als ``pico_seconds`` misst."""
        return pico_seconds / self.rate

    @property
    def offset(self) -> float | None:
        return self.syncs[-1].offset if self.syncs else None

    def ts(self, up: float) -> int | None:
        """``ts`` zu einem ``up``: ganze Unix-Sekunden, ``None`` vor der ersten Synchronisation."""
        offset = self.offset
        return None if offset is None else math.floor(up + offset)

    def sync(self, t: float, rng: random.Random) -> NtpSync:
        """NTP-Synchronisation zur wahren Zeit ``t``."""
        up = self.up(t)
        true_offset = t - up
        offset = true_offset + rng.gauss(0.0, self.sync_jitter_s)
        previous = self.syncs[-1].offset if self.syncs else UNSYNCED_RTC_EPOCH
        sync = NtpSync(
            up=up,
            offset=offset,
            corr=round(offset - previous, 3),
            true_offset=true_offset,
        )
        self.syncs.append(sync)
        return sync
