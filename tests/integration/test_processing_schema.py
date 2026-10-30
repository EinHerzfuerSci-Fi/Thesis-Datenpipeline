"""Schema für den processor (docs/plan-processor.md, 11 und Schritt 2): CHECKs und Indizes
von ``raw_processing``, Rechte der Rolle ``processor``, Chunk-Ausschluss der Abholabfrage."""

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, LiteralString

import psycopg
import pytest
from psycopg import sql

pytestmark = pytest.mark.integration

DEV = "e6614103e7a1b2c3"
TS = datetime(2026, 10, 6, 12, 0, tzinfo=UTC)


def raw_message(conn: psycopg.Connection, ts: datetime = TS, **cols: Any) -> int:
    """Eine Zeile in ``raw_messages`` (als ``ingestor``); liefert ``id``."""
    values = {
        "ts_received": ts,
        "source": "mqtt",
        "topic": f"thesis/{DEV}/data",
        "device_id": DEV,
        "payload": "{}",
        **cols,
    }
    query = sql.SQL("INSERT INTO raw_messages ({}) VALUES ({}) RETURNING id").format(
        sql.SQL(", ").join(map(sql.Identifier, values)),
        sql.SQL(", ").join(sql.Placeholder() * len(values)),
    )
    row = conn.execute(query, list(values.values())).fetchone()
    assert row is not None
    return row[0]


def copy_rows(
    conn: psycopg.Connection, table: str, columns: Sequence[str], rows: list[tuple]
) -> None:
    query = sql.SQL("COPY {} ({}) FROM STDIN").format(
        sql.Identifier(table), sql.SQL(", ").join(map(sql.Identifier, columns))
    )
    with conn.cursor() as cur, cur.copy(query) as copy:
        for row in rows:
            copy.write_row(row)


TCS_CHANNELS = (
    "f1",
    "f2",
    "f3",
    "f4",
    "f5",
    "f6",
    "f7",
    "f8",
    "fz",
    "fy",
    "fxl",
    "nir",
    "vis",
)


def stand(raw_id: int, result: str = "ok", ts: datetime = TS, **cols: Any) -> dict:
    return {
        "raw_id": raw_id,
        "ts_received": ts,
        "processor_version": "test",
        "result": result,
        "source": "mqtt",
        **cols,
    }


def insert_stand(conn: psycopg.Connection, row: dict) -> None:
    copy_rows(conn, "raw_processing", list(row), [tuple(row.values())])


# CHECKs (P8)


@pytest.mark.parametrize(
    ("cols", "constraint"),
    [
        ({"result": "error"}, "raw_processing_error_fields"),
        (
            {"result": "error", "error_stage": "json", "error_code": "json_invalid"},
            "raw_processing_error_fields",
        ),
        ({"result": "ok", "error_stage": "json"}, "raw_processing_error_fields"),
        ({"result": "ok", "error_code": "x"}, "raw_processing_error_fields"),
        ({"result": "duplicate"}, "raw_processing_duplicate_of"),
        ({"result": "conflict"}, "raw_processing_duplicate_of"),
        (
            {"result": "superseded", "duplicate_of": "first"},
            "raw_processing_duplicate_of",
        ),
        (
            {"result": "duplicate", "duplicate_of": "self"},
            "raw_processing_duplicate_of_not_self",
        ),
    ],
    ids=[
        "error_ohne_angaben",
        "error_ohne_meldung",
        "ok_mit_stufe",
        "ok_mit_code",
        "duplicate_ohne_verweis",
        "conflict_ohne_verweis",
        "superseded_mit_verweis",
        "verweis_auf_sich",
    ],
)
def test_checks_lehnen_ab(raw_db, cols, constraint):
    with raw_db.connect("ingestor") as conn:
        first, raw_id = raw_message(conn), raw_message(conn)
    refs = {"first": first, "self": raw_id}
    row = stand(raw_id, **{k: refs.get(v, v) for k, v in cols.items()})
    with (
        pytest.raises(psycopg.errors.CheckViolation) as caught,
        raw_db.connect("processor") as conn,
    ):
        insert_stand(conn, row)
    assert caught.value.diag.constraint_name == constraint


def test_checks_lassen_gueltige_zeilen_zu(raw_db):
    with raw_db.connect("ingestor") as conn:
        first, dup, conf, err = (raw_message(conn) for _ in range(4))
    rows = [
        stand(first),
        stand(dup, "duplicate", duplicate_of=first),
        stand(conf, "conflict", duplicate_of=first),
        stand(
            err, "error", error_stage="json", error_code="json_invalid", error="kaputt"
        ),
    ]
    with raw_db.connect("processor") as conn, conn.transaction():
        for row in rows:
            insert_stand(conn, row)
    assert raw_db.scalar("SELECT count(*) FROM raw_processing") == 4
    assert raw_db.scalar("SELECT count(*) FROM processing_anomalies") == 0


# Rechte: alles, was der processor schreibt (plan-processor.md 5.4), als processor


@pytest.mark.parametrize(
    ("step", "error"),
    [
        (("dark", 50, 5, 0, 0), "run_captures_timing"),
        (("nir", 20, 5, 0, 0), "run_captures_timing"),
        (("blue", 20, 0, 10, 0), "run_captures_timing"),
        (("blue", 20, 100, 10, 50), "run_captures_timing"),
        (("dark", 20, 0, 0, 0), "run_captures_one_dark"),
    ],
    ids=[
        "dark_mit_led",
        "lit_ohne_on",
        "gated_ohne_puls",
        "gated_mit_on",
        "zweimal_dark",
    ],
)
def test_run_captures_regeln(raw_db, step, error):
    """Timing-Regeln von CaptureStep (Spec 0.6.0) und genau ein dark je Messreihe."""
    insert = (
        "INSERT INTO run_captures (device_id, run_id, capture_idx, ill, gap_ms,"
        " settle_ms, delay_ms, on_ms) VALUES (%s, 0, %s, %s, %s, %s, %s, %s)"
    )
    with raw_db.connect("processor") as conn:
        conn.execute("INSERT INTO devices VALUES (%s, %s)", (DEV, TS))
        conn.execute(
            "INSERT INTO boots (device_id, boot_id, is_placeholder, created_at,"
            " ts_anchor) VALUES (%s, 0, true, %s, %s)",
            (DEV, TS, TS),
        )
        conn.execute(
            "INSERT INTO runs (device_id, run_id, boot_id, is_placeholder, created_at)"
            " VALUES (%s, 0, 0, true, %s)",
            (DEV, TS),
        )
        conn.execute(insert, (DEV, 0, "dark", 50, 0, 0, 0))
        conn.commit()
        with pytest.raises(psycopg.errors.IntegrityError) as caught:
            conn.execute(insert, (DEV, 1, *step))
    assert caught.value.diag.constraint_name == error


def test_processor_schreibt_alle_tabellen(raw_db):
    session, cmd = uuid.uuid4(), uuid.uuid4()
    with raw_db.connect("ingestor") as conn:
        raw_id = raw_message(conn)
        import_id = conn.execute(
            "INSERT INTO imports (file_hash, file_name, archive_path, status, lines_total)"
            " VALUES (%s, 'a.jsonl', 'archive/a.jsonl', 'landed', 0) RETURNING import_id",
            ("0" * 64,),
        ).fetchone()[0]

    head = (DEV, 0, 0, 0, "mqtt", TS, TS, "synced", 1000, TS)
    head_cols = (
        "device_id",
        "boot_id",
        "run_id",
        "seq",
        "source",
        "ts_device",
        "ts_device_reported",
        "ts_quality",
        "uptime_ms",
        "ts_received",
    )
    with raw_db.connect("processor") as conn, conn.transaction():
        # Platzhalter (I8): INSERT … ON CONFLICT DO NOTHING, zweimal.
        for _ in range(2):
            conn.execute(
                "INSERT INTO devices (device_id, first_seen) VALUES (%s, %s)"
                " ON CONFLICT DO NOTHING",
                (DEV, TS),
            )
            conn.execute(
                "INSERT INTO sessions (session_id, is_placeholder, ts_received)"
                " VALUES (%s, true, %s) ON CONFLICT DO NOTHING",
                (session, TS),
            )
            conn.execute(
                "INSERT INTO boots (device_id, boot_id, is_placeholder, created_at,"
                " ts_anchor) VALUES (%s, 0, true, %s, %s) ON CONFLICT DO NOTHING",
                (DEV, TS, TS),
            )
            conn.execute(
                "INSERT INTO runs (device_id, run_id, boot_id, is_placeholder, created_at)"
                " VALUES (%s, 0, 0, true, %s) ON CONFLICT DO NOTHING",
                (DEV, TS),
            )
        # Auffüllen der Platzhalter (spaltenweises UPDATE).
        conn.execute(
            "UPDATE sessions SET is_placeholder = false, title = 't',"
            " variety = 'normal', created_at = %s, ts_received = %s"
            " WHERE session_id = %s",
            (TS, TS, session),
        )
        conn.execute(
            "UPDATE boots SET is_placeholder = false, fw = '0.3.0',"
            " ts_device = %s, ts_device_reported = %s, ts_quality = 'synced',"
            " uptime_ms = 0, ts_received = %s, source = 'mqtt', ds18b20_rom = %s"
            " WHERE device_id = %s AND boot_id = 0",
            (TS, TS, TS, "28" + "0" * 14, DEV),
        )
        conn.execute(
            "UPDATE runs SET is_placeholder = false, session_id = %s,"
            " planned_duration_s = 60, start_cmd_id = %s, ts_start = %s,"
            " ts_quality_start = 'synced', uptime_start_ms = 0, seq_start = 0,"
            " profile = 'standard', sample_interval_ms = 1000, gain_mode = 'fixed'"
            " WHERE device_id = %s AND run_id = 0",
            (session, cmd, TS, DEV),
        )
        conn.execute(
            "INSERT INTO run_events (device_id, run_id, ts, old_state, new_state,"
            " trigger, source) VALUES (%s, 0, %s, 'running', 'running', 'run_start',"
            " 'mqtt')",
            (DEV, TS),
        )
        # Datentabellen per COPY direkt in die Zieltabelle (O1).
        copy_rows(
            conn,
            "measurements",
            (*head_cols, "dht22_t_c"),
            [(*head, 21.5)],
        )
        copy_rows(
            conn,
            "run_captures",
            (
                "device_id",
                "run_id",
                "capture_idx",
                "ill",
                "gap_ms",
                "settle_ms",
                "delay_ms",
                "on_ms",
            ),
            [(DEV, 0, 0, "dark", 50, 0, 0, 0), (DEV, 0, 1, "blue", 20, 100, 10, 0)],
        )
        tcs = (0, "dark", False, 0, 0, 0, 0, 9, 29, 599, *([10] * 13), None, None, False)
        copy_rows(
            conn,
            "tcs_captures",
            (
                *head_cols,
                "capture_idx",
                "ill",
                "gated",
                "led_nir",
                "led_blue",
                "led_vis",
                "dt_ms",
                "gain",
                "atime",
                "astep",
                *TCS_CHANNELS,
                "vis_2",
                "vis_3",
                "sat",
            ),
            [(*head, *tcs)],
        )
        tele = (180000, 28.0, "CONNECTED", 0, 1, 0, "DISCONNECTED", 0, 256)
        copy_rows(
            conn,
            "telemetry",
            (
                *head_cols,
                "mem_free_b",
                "cpu_temp_c",
                "mqtt_state",
                "mqtt_reconnects",
                "mqtt_pub_ok",
                "mqtt_pub_fail",
                "sd_state",
                "buf_fill",
                "buf_cap",
            ),
            [(*head, *tele)],
        )
        copy_rows(
            conn,
            "alerts",
            (*head_cols, "alert_id", "state", "src", "sev", "ref_seq"),
            [(*head, "temp_high", "raised", "dht22", "warn", 0)],
        )
        copy_rows(
            conn,
            "errors",
            (*head_cols, "module", "reason", "code"),
            [(*head, "ds18b20", "no response", 1)],
        )
        copy_rows(
            conn,
            "logs",
            (*head_cols, "level", "module", "message"),
            [(*head, "info", "main", "boot complete")],
        )
        copy_rows(
            conn,
            "command_acks",
            (*head_cols, "cmd_id", "result"),
            [(*head, cmd, "ok")],
        )
        copy_rows(
            conn,
            "commands",
            ("cmd_id", "action", "dur_s", "session_id", "ts_sent", "ts_received"),
            [(cmd, "start", 60, session, TS, TS)],
        )
        copy_rows(
            conn,
            "device_status",
            ("device_id", "status", "ts_received", "mqtt_retained"),
            [(DEV, "online", TS, False)],
        )
        copy_rows(
            conn,
            "annotations",
            ("annotation_id", "ts", "note", "device_id", "run_id", "ts_received"),
            [(uuid.uuid4(), TS, "Notiz", DEV, 0, TS)],
        )
        copy_rows(
            conn,
            "run_tags",
            ("tag_id", "device_id", "run_id", "key", "value", "ts", "ts_received"),
            [(uuid.uuid4(), DEV, 0, "setup", "a", TS, TS)],
        )
        insert_stand(conn, stand(raw_id, kind="data", device_id=DEV, run_id=0, seq=0))
        # Abschluss eines SD-Imports und Ende der Messreihe.
        conn.execute(
            "UPDATE runs SET state = 'finished', end_reason = 'duration',"
            " ts_end = %s, ts_quality_end = 'synced', uptime_end_ms = 1000,"
            " seq_end = 1, n_data = 1, sd_imported_at = %s"
            " WHERE device_id = %s AND run_id = 0",
            (TS, TS, DEV),
        )
        conn.execute(
            "UPDATE imports SET status = 'complete' WHERE import_id = %s", (import_id,)
        )
    assert raw_db.scalar("SELECT count(*) FROM runs_current") == 1


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE runs SET boot_id = 1",
        "UPDATE raw_messages SET payload = 'x'",
        "UPDATE imports SET file_name = 'x'",
        "DELETE FROM measurements",
        "TRUNCATE measurements",
        (
            "INSERT INTO clock_corrections (device_id, boot_id, up_from_ms, offset_ms,"
            " uncertainty_ms, correction_version, analysis_version)"
            " VALUES ('e6614103e7a1b2c3', 0, 0, 0, 0, 1, 'x')"
        ),
    ],
    ids=["runs_boot_id", "raw_messages", "imports_file", "delete", "truncate", "clock"],
)
def test_processor_darf_nicht(raw_db, statement):
    with (
        pytest.raises(psycopg.errors.InsufficientPrivilege),
        raw_db.connect("processor") as conn,
    ):
        conn.execute(statement)


# Indizes und Chunk-Ausschluss


def explain(conn: psycopg.Connection, query: Any, params: Sequence[Any] = ()) -> str:
    plan = conn.execute(sql.SQL("EXPLAIN (COSTS OFF) ") + query, params).fetchall()
    return "\n".join(row[0] for row in plan)


FIRST_COPY: dict[str, tuple[LiteralString, tuple[Any, ...]]] = {
    "raw_processing_first_data": (
        (
            "SELECT raw_id FROM raw_processing WHERE kind = 'data'"
            " AND result IN ('ok', 'superseded') AND device_id = %s AND run_id = 0"
            " AND seq = 5 AND source = 'mqtt' AND ts_received >= %s"
        ),
        (DEV, TS - timedelta(days=1)),
    ),
    "raw_processing_first_boot": (
        (
            "SELECT raw_id FROM raw_processing WHERE kind = 'tele'"
            " AND seq IS NOT NULL AND result IN ('ok', 'superseded') AND device_id = %s"
            " AND boot_id = 0 AND seq = 5 AND source = 'mqtt' AND ts_received >= %s"
        ),
        (DEV, TS - timedelta(days=1)),
    ),
    "raw_processing_first_uuid": (
        (
            "SELECT raw_id FROM raw_processing WHERE kind = 'tag'"
            " AND record_uuid IS NOT NULL AND result IN ('ok', 'superseded')"
            " AND record_uuid = %s"
        ),
        (uuid.uuid4(),),
    ),
}


@pytest.mark.parametrize("index", list(FIRST_COPY))
def test_suche_der_ersten_kopie_nutzt_index(raw_db, index):
    query, params = FIRST_COPY[index]
    with raw_db.connect("ingestor") as conn:
        ids = [raw_message(conn) for _ in range(3)]
    with raw_db.connect("processor") as conn:
        for raw_id in ids:
            insert_stand(conn, stand(raw_id, kind="tele", device_id=DEV, boot_id=0))
        conn.execute("SET enable_seqscan = off")
        plan = explain(conn, sql.SQL(query), params)
    assert index in plan, plan


def test_fensterabfrage_liest_nur_juengste_chunks(raw_db):
    """Die Abholabfrage (plan-processor.md 4.2) schließt ältere Chunks aus (now())."""
    now = datetime.now(UTC)
    with raw_db.connect("ingestor") as conn:
        for days in (3, 2, 1, 0):
            raw_message(conn, now - timedelta(days=days))
    window = sql.SQL(
        "SELECT m.id FROM raw_messages m"
        " WHERE m.ts_received >= now() - interval '10 minutes'"
        " AND NOT EXISTS (SELECT 1 FROM raw_processing p"
        " WHERE p.raw_id = m.id AND p.ts_received = m.ts_received)"
        " ORDER BY m.ts_received, m.id LIMIT 1000"
    )
    with raw_db.connect("processor") as conn:
        plan = conn.execute(sql.SQL("EXPLAIN (ANALYZE, COSTS OFF) ") + window).fetchall()
    text = "\n".join(row[0] for row in plan)
    scanned = {
        line.split(" on ")[1].split()[0]
        for line in text.splitlines()
        if " on _hyper_" in line and "Scan" in line
    }
    # Höchstens der jüngste Chunk von raw_messages und der passende von raw_processing.
    assert 1 <= len(scanned) <= 2, text
