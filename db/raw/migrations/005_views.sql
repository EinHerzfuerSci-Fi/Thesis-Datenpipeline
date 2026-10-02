CREATE VIEW devices_current AS
SELECT
    d.device_id,
    n.hardware_rev,
    n.notes,
    b.boot_id,
    b.device_name,
    b.fw,
    ls.last_seen,
    st.status,
    sc.status_since
FROM devices d
LEFT JOIN device_notes n ON n.device_id = d.device_id
LEFT JOIN LATERAL (
    SELECT boot_id, device_name, fw
    FROM boots
    WHERE device_id = d.device_id AND NOT is_placeholder
    ORDER BY boot_id DESC
    LIMIT 1
) b ON true
LEFT JOIN LATERAL (
    SELECT ts_received AS last_seen
    FROM raw_messages
    WHERE device_id = d.device_id
    ORDER BY ts_received DESC
    LIMIT 1
) ls ON true
LEFT JOIN LATERAL (
    SELECT status
    FROM device_status
    WHERE device_id = d.device_id
    ORDER BY ts_received DESC
    LIMIT 1
) st ON true
LEFT JOIN LATERAL (
    SELECT ts_received AS status_since
    FROM device_status
    WHERE device_id = d.device_id AND NOT mqtt_retained
    ORDER BY ts_received DESC
    LIMIT 1
) sc ON true;


CREATE VIEW run_tags_current AS
SELECT device_id, run_id, key, value, ts
FROM (
    SELECT DISTINCT ON (device_id, run_id, key) device_id, run_id, key, value, ts
    FROM run_tags
    ORDER BY device_id, run_id, key, ts DESC, ts_received DESC
) latest
WHERE value IS NOT NULL;


CREATE VIEW alerts_current AS
SELECT DISTINCT ON (device_id, alert_id)
    device_id, alert_id, state, sev, src, val, thr, ts_device, boot_id, run_id
FROM alerts
ORDER BY device_id, alert_id, ts_device DESC, boot_id DESC, seq DESC;


CREATE VIEW clock_corrections_current AS
SELECT c.*
FROM clock_corrections c
WHERE c.correction_version = (
    SELECT max(correction_version)
    FROM clock_corrections m
    WHERE m.device_id = c.device_id AND m.boot_id = c.boot_id
);


CREATE VIEW measurements_corrected AS
SELECT
    x.*,
    to_timestamp(
        (x.uptime_ms + c.offset_ms
         + coalesce(c.drift_ppm, 0) * 1e-6 * (x.uptime_ms - c.up_from_ms)) / 1000.0
    ) AS ts_corrected,
    c.correction_version
FROM measurements x
LEFT JOIN LATERAL (
    SELECT offset_ms, drift_ppm, up_from_ms, correction_version
    FROM clock_corrections_current
    WHERE device_id = x.device_id
      AND boot_id = x.boot_id
      AND up_from_ms <= x.uptime_ms
      AND (up_to_ms IS NULL OR x.uptime_ms < up_to_ms)
    ORDER BY up_from_ms DESC
    LIMIT 1
) c ON true;


CREATE VIEW tcs_captures_corrected AS
SELECT
    x.*,
    to_timestamp(
        (x.uptime_ms + c.offset_ms
         + coalesce(c.drift_ppm, 0) * 1e-6 * (x.uptime_ms - c.up_from_ms)) / 1000.0
    ) AS ts_corrected,
    c.correction_version
FROM tcs_captures x
LEFT JOIN LATERAL (
    SELECT offset_ms, drift_ppm, up_from_ms, correction_version
    FROM clock_corrections_current
    WHERE device_id = x.device_id
      AND boot_id = x.boot_id
      AND up_from_ms <= x.uptime_ms
      AND (up_to_ms IS NULL OR x.uptime_ms < up_to_ms)
    ORDER BY up_from_ms DESC
    LIMIT 1
) c ON true;


CREATE VIEW errors_corrected AS
SELECT
    x.*,
    to_timestamp(
        (x.uptime_ms + c.offset_ms
         + coalesce(c.drift_ppm, 0) * 1e-6 * (x.uptime_ms - c.up_from_ms)) / 1000.0
    ) AS ts_corrected,
    c.correction_version
FROM errors x
LEFT JOIN LATERAL (
    SELECT offset_ms, drift_ppm, up_from_ms, correction_version
    FROM clock_corrections_current
    WHERE device_id = x.device_id
      AND boot_id = x.boot_id
      AND up_from_ms <= x.uptime_ms
      AND (up_to_ms IS NULL OR x.uptime_ms < up_to_ms)
    ORDER BY up_from_ms DESC
    LIMIT 1
) c ON true;


CREATE VIEW logs_corrected AS
SELECT
    x.*,
    to_timestamp(
        (x.uptime_ms + c.offset_ms
         + coalesce(c.drift_ppm, 0) * 1e-6 * (x.uptime_ms - c.up_from_ms)) / 1000.0
    ) AS ts_corrected,
    c.correction_version
FROM logs x
LEFT JOIN LATERAL (
    SELECT offset_ms, drift_ppm, up_from_ms, correction_version
    FROM clock_corrections_current
    WHERE device_id = x.device_id
      AND boot_id = x.boot_id
      AND up_from_ms <= x.uptime_ms
      AND (up_to_ms IS NULL OR x.uptime_ms < up_to_ms)
    ORDER BY up_from_ms DESC
    LIMIT 1
) c ON true;


CREATE VIEW open_placeholders AS
SELECT 'placeholder' AS kind, 'boots' AS table_name,
       device_id, boot_id, NULL::integer AS run_id, NULL::uuid AS session_id,
       created_at AS since
FROM boots
WHERE is_placeholder
UNION ALL
SELECT 'placeholder', 'runs', device_id, boot_id, run_id, NULL::uuid, created_at
FROM runs
WHERE is_placeholder
UNION ALL
SELECT 'placeholder', 'sessions', NULL, NULL, NULL, session_id, ts_received
FROM sessions
WHERE is_placeholder
UNION ALL
SELECT 'orphan', 'run_tags', t.device_id, NULL, t.run_id, NULL::uuid, min(t.ts_received)
FROM run_tags t
WHERE NOT EXISTS (SELECT 1 FROM runs r WHERE r.device_id = t.device_id AND r.run_id = t.run_id)
GROUP BY t.device_id, t.run_id
UNION ALL
SELECT 'orphan', 'annotations', a.device_id, NULL, a.run_id, NULL::uuid, min(a.ts_received)
FROM annotations a
WHERE a.run_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.device_id = a.device_id AND r.run_id = a.run_id)
GROUP BY a.device_id, a.run_id
UNION ALL
SELECT 'orphan', 'device_notes', n.device_id, NULL, NULL, NULL::uuid, NULL::timestamptz
FROM device_notes n
WHERE NOT EXISTS (SELECT 1 FROM devices d WHERE d.device_id = n.device_id)
UNION ALL
SELECT 'orphan', 'run_notes', n.device_id, NULL, n.run_id, NULL::uuid, NULL::timestamptz
FROM run_notes n
WHERE NOT EXISTS (SELECT 1 FROM runs r WHERE r.device_id = n.device_id AND r.run_id = n.run_id);


CREATE VIEW runs_current AS
SELECT
    r.*,
    n.notes,
    CASE
        WHEN r.state = 'finished' THEN 'finished'
        WHEN EXISTS (
            SELECT 1 FROM boots b
            WHERE b.device_id = r.device_id AND b.boot_id > r.boot_id
        ) OR EXISTS (
            SELECT 1 FROM runs newer
            WHERE newer.device_id = r.device_id AND newer.run_id > r.run_id
        ) THEN 'aborted'
        WHEN r.planned_duration_s IS NOT NULL
            AND r.created_at + make_interval(secs => r.planned_duration_s)
                + interval '20 minutes' < now() THEN 'overdue'
        ELSE 'running'
    END AS effective_state
FROM runs r
LEFT JOIN run_notes n ON n.device_id = r.device_id AND n.run_id = r.run_id;


CREATE VIEW processing_backlog AS
SELECT
    m.id AS raw_id,
    m.ts_received,
    m.source,
    m.topic,
    m.device_id,
    m.import_id,
    now() - m.ts_received AS age
FROM raw_messages m
WHERE NOT EXISTS (
    SELECT 1 FROM raw_processing p
    WHERE p.raw_id = m.id AND p.ts_received = m.ts_received
);


CREATE VIEW processing_anomalies AS
SELECT 'orphan' AS anomaly, p.raw_id, p.ts_received, p.duplicate_of
FROM raw_processing p
WHERE NOT EXISTS (
    SELECT 1 FROM raw_messages m
    WHERE m.id = p.raw_id AND m.ts_received = p.ts_received
)
UNION ALL
SELECT 'duplicate_of_missing', p.raw_id, p.ts_received, p.duplicate_of
FROM raw_processing p
WHERE p.duplicate_of IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM raw_messages m WHERE m.id = p.duplicate_of)
UNION ALL
SELECT 'duplicate_of_self', p.raw_id, p.ts_received, p.duplicate_of
FROM raw_processing p
WHERE p.duplicate_of = p.raw_id
UNION ALL
SELECT 'duplicate_of_other_source', p.raw_id, p.ts_received, p.duplicate_of
FROM raw_processing p
JOIN raw_messages orig ON orig.id = p.duplicate_of
WHERE orig.source <> p.source
UNION ALL
SELECT 'duplicate_of_chain', p.raw_id, p.ts_received, p.duplicate_of
FROM raw_processing p
JOIN raw_processing orig ON orig.raw_id = p.duplicate_of
WHERE orig.result IN ('duplicate', 'conflict');


CREATE VIEW imports_summary AS
SELECT
    i.*,
    c.device_id,
    c.device_count,
    c.lines_ok,
    c.lines_duplicate,
    c.lines_conflict,
    c.lines_error,
    c.lines_superseded,
    c.lines_ignored,
    c.lines_unprocessed
FROM imports i
LEFT JOIN LATERAL (
    SELECT
        min(p.device_id) AS device_id,
        count(DISTINCT p.device_id) AS device_count,
        count(*) FILTER (WHERE p.result = 'ok') AS lines_ok,
        count(*) FILTER (WHERE p.result = 'duplicate') AS lines_duplicate,
        count(*) FILTER (WHERE p.result = 'conflict') AS lines_conflict,
        count(*) FILTER (WHERE p.result = 'error') AS lines_error,
        count(*) FILTER (WHERE p.result = 'superseded') AS lines_superseded,
        count(*) FILTER (WHERE p.result = 'ignored') AS lines_ignored,
        count(*) FILTER (WHERE p.raw_id IS NULL) AS lines_unprocessed
    FROM raw_messages m
    LEFT JOIN raw_processing p ON p.raw_id = m.id AND p.ts_received = m.ts_received
    WHERE m.import_id = i.import_id
) c ON true;


CREATE VIEW ingest_connections AS
WITH ordered AS (
    SELECT
        e.*,
        lead(e.event) OVER w AS next_event,
        lead(e.ts) OVER w AS next_ts
    FROM ingest_events e
    WINDOW w AS (ORDER BY e.ts, e.id)
)
SELECT
    o.ingest_run_id,
    o.ts AS connected_from,
    o.session_present,
    CASE WHEN o.next_event = 'disconnected' THEN o.next_ts END AS connected_until,
    CASE o.next_event
        WHEN 'disconnected' THEN 'disconnected'
        WHEN 'start' THEN 'crash'
        WHEN 'connected' THEN 'lost'
        WHEN 'stop' THEN 'lost'
    END AS end_kind,
    CASE WHEN o.next_event IN ('start', 'connected', 'stop') THEN o.next_ts END AS end_before,
    last_msg.ts_received AS end_after
FROM ordered o
LEFT JOIN LATERAL (
    SELECT max(m.ts_received) AS ts_received
    FROM raw_messages m
    WHERE m.source = 'mqtt'
      AND m.ts_received >= o.ts
      AND m.ts_received < o.next_ts
) last_msg ON o.next_event IN ('start', 'connected', 'stop')
WHERE o.event = 'connected';
