"""CPU- und Speichermessung: eigener Prozess, Docker-Container (cgroup) und WAL."""

import os
import resource
import time
from dataclasses import dataclass
from pathlib import Path

import psycopg

_CGROUP_ROOTS = (
    Path("/sys/fs/cgroup/cpuacct/docker"),  # cgroup v1
    Path("/sys/fs/cgroup/docker"),  # cgroup v2 (cgroupfs-Treiber)
    Path("/sys/fs/cgroup/system.slice"),  # cgroup v2 (systemd-Treiber)
)


def container_cpu_s(container_id: str) -> float:
    """Gesamte CPU-Zeit aller Prozesse eines Containers in Sekunden."""
    for root in _CGROUP_ROOTS:
        v1 = root / container_id / "cpuacct.usage"
        if v1.exists():
            return int(v1.read_text()) / 1e9
        for name in (container_id, f"docker-{container_id}.scope"):
            v2 = root / name / "cpu.stat"
            if v2.exists():
                for line in v2.read_text().splitlines():
                    key, value = line.split()
                    if key == "usage_usec":
                        return int(value) / 1e6
    raise FileNotFoundError(f"cgroup von {container_id} nicht gefunden")


def container_mem_b(container_id: str) -> int:
    for path in (
        Path("/sys/fs/cgroup/memory/docker") / container_id / "memory.usage_in_bytes",
        Path("/sys/fs/cgroup/docker") / container_id / "memory.current",
    ):
        if path.exists():
            return int(path.read_text())
    return -1


def self_cpu_s() -> float:
    t = os.times()
    return t.user + t.system


def self_max_rss_b() -> int:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024


def wal_lsn(conn: psycopg.Connection) -> int:
    return conn.execute("SELECT pg_current_wal_lsn() - '0/0'::pg_lsn").fetchone()[0]


@dataclass
class Sample:
    wall: float
    cpu_self: float
    cpu_db: float
    wal: int

    @classmethod
    def take(cls, conn: psycopg.Connection, db_container: str) -> Sample:
        return cls(
            time.perf_counter(),
            self_cpu_s(),
            container_cpu_s(db_container),
            wal_lsn(conn),
        )

    def __sub__(self, other: Sample) -> Sample:
        return Sample(
            self.wall - other.wall,
            self.cpu_self - other.cpu_self,
            self.cpu_db - other.cpu_db,
            self.wal - other.wal,
        )
