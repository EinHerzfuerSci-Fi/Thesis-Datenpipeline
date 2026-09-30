CREATE VIEW devices_current AS
SELECT
    d.device_id,
    d.hardware_rev,
    d.notes,
    b.boot_id,
    b.device_name,
    b.fw,
    ls.last_seen,
    st.status,
    sc.status_since
FROM devices d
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
GROUP BY a.device_id, a.run_id;
