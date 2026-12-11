import os
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from pipeline.common.dumps import (
    TableCheck,
    compare_counts,
    dump_name,
    latest_dump,
    prune_dumps,
    prune_stale_tmp,
    snapshot_mismatches,
    tmp_path,
)

SERVICES = ("db-raw", "db-results")


def touch(folder: Path, name: str) -> Path:
    path = folder / name
    path.write_bytes(b"x")
    return path


def test_name_in_utc_and_sortable():
    local = datetime(2026, 11, 23, 15, 4, 5, tzinfo=timezone(timedelta(hours=1)))
    assert dump_name("db-raw", local) == "db-raw-20261123T140405Z.dump"


def test_tmp_path_per_process():
    final = Path("/d/db-raw-20261123T140405Z.dump")
    assert tmp_path(final, 42).name == "db-raw-20261123T140405Z.dump.42.tmp"


def test_prune_keeps_newest_per_service(tmp_path: Path):
    start = datetime(2026, 11, 23, tzinfo=UTC)
    for hour in range(5):
        at = start + timedelta(hours=hour)
        for service in SERVICES:
            touch(tmp_path, dump_name(service, at))
    other = touch(tmp_path, "notizen.txt")

    removed = prune_dumps(tmp_path, SERVICES, keep=2)

    assert len(removed) == 6
    left = sorted(p.name for p in tmp_path.iterdir())
    assert left == [
        "db-raw-20261123T030000Z.dump",
        "db-raw-20261123T040000Z.dump",
        "db-results-20261123T030000Z.dump",
        "db-results-20261123T040000Z.dump",
        other.name,
    ]


def test_prune_ignores_tmp_and_foreign_names(tmp_path: Path):
    tmp = touch(tmp_path, "db-raw-20261123T000000Z.dump.7.tmp")
    foreign = touch(tmp_path, "db-raw-2026-kopie.dump")
    keep = touch(tmp_path, "db-raw-20261123T010000Z.dump")

    assert prune_dumps(tmp_path, SERVICES, keep=1) == []
    assert tmp.exists() and foreign.exists() and keep.exists()


def test_prune_rejects_keep_zero(tmp_path: Path):
    with pytest.raises(ValueError):
        prune_dumps(tmp_path, SERVICES, keep=0)


def test_stale_tmp_only_when_old(tmp_path: Path):
    now = datetime(2026, 11, 23, 12, tzinfo=UTC)
    old = touch(tmp_path, "db-raw-20261121T000000Z.dump.1.tmp")
    fresh = touch(tmp_path, "db-raw-20261123T115900Z.dump.2.tmp")
    two_days = (now - timedelta(days=2)).timestamp()
    os.utime(old, (two_days, two_days))
    a_minute = (now - timedelta(minutes=1)).timestamp()
    os.utime(fresh, (a_minute, a_minute))

    assert prune_stale_tmp(tmp_path, now, timedelta(days=1)) == [old]
    assert fresh.exists()


def test_latest_dump_newest_of_service(tmp_path: Path):
    touch(tmp_path, "db-raw-20261122T000000Z.dump")
    newest = touch(tmp_path, "db-raw-20261123T000000Z.dump")
    touch(tmp_path, "db-results-20261124T000000Z.dump")
    touch(tmp_path, "db-raw-20261125T000000Z.dump.9.tmp")

    assert latest_dump(tmp_path, "db-raw") == newest


def test_latest_dump_none(tmp_path: Path):
    assert latest_dump(tmp_path, "db-raw") is None


def test_compare_only_hard_problems():
    checks = {
        c.name: c
        for c in compare_counts(
            {"same": 5, "grew": 3, "rebuilt": 9, "emptied": 0, "dropped": 4},
            {"same": 5, "grew": 7, "rebuilt": 2, "emptied": 6, "new": 1},
        )
    }
    assert {n: c.problem for n, c in checks.items() if c.problem} == {
        "emptied": "leer im Dump, live gefüllt",
        "new": "fehlt im Dump",
    }
    assert {n for n, c in checks.items() if c.differs} == {
        "grew",
        "rebuilt",
        "emptied",
        "new",
    }


def test_compare_without_live():
    checks = compare_counts({"a": 0, "b": 2}, None)
    assert checks == [TableCheck("a", 0, None), TableCheck("b", 2, None)]
    assert not any(c.problem or c.differs for c in checks)


def test_snapshot_matches_exactly():
    counts = {"public.raw_messages": 10, "public.runs": 0}
    assert snapshot_mismatches(counts, dict(counts)) == []


def test_snapshot_reports_every_difference():
    expected = {"public.a": 1, "public.b": 2}
    restored = {"public.b": 3, "public.c": 0}
    assert snapshot_mismatches(expected, restored) == [
        "public.a: fehlt nach dem Einspielen (Snapshot 1)",
        "public.b: Snapshot 2, eingespielt 3",
        "public.c: nicht im Snapshot, eingespielt 0",
    ]
