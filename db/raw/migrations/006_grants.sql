-- ingestor (MQTT-Ingestor und SD-Importer) -----------------------------------------

GRANT INSERT ON
    raw_messages,
    measurements,
    tcs_captures,
    telemetry,
    alerts,
    errors,
    logs,
    command_acks,
    commands,
    device_status,
    annotations,
    run_events,
    run_tags,
    devices,
    boots,
    sessions,
    runs,
    imports
TO ingestor;

GRANT UPDATE (
    is_placeholder,
    fw,
    device_name,
    reset_cause,
    sample_interval_ms,
    has_ds18b20,
    has_dht22,
    has_tcs3448,
    ds18b20_rom,
    ds18b20_resolution_bits,
    tcs_smux_mode,
    tcs_agc,
    led_nir_peak_nm,
    led_blue_peak_nm,
    led_vis_peak_nm,
    capture_sequence,
    capture_settle_ms,
    capture_on_ms,
    pio_hz,
    pio_prog,
    pwm_hz,
    pwm_sync,
    sd_total_b,
    sd_free_b,
    ts_device,
    ts_device_reported,
    ts_quality,
    uptime_ms,
    ts_received,
    source
) ON boots TO ingestor;

GRANT UPDATE (
    is_placeholder,
    title,
    variety,
    created_at,
    ts_received
) ON sessions TO ingestor;

GRANT UPDATE (
    is_placeholder,
    session_id,
    planned_duration_s,
    start_cmd_id,
    ts_start,
    ts_quality_start,
    uptime_start_ms,
    seq_start,
    stop_cmd_id,
    ts_end,
    ts_quality_end,
    uptime_end_ms,
    seq_end,
    n_data,
    state,
    end_reason,
    sd_imported_at
) ON runs TO ingestor;

GRANT UPDATE (
    status,
    lines_total,
    lines_ok,
    lines_error,
    lines_duplicate
) ON imports TO ingestor;

-- evaluator (Auswertung) -----------------------------------------------------------

GRANT INSERT, UPDATE, DELETE ON clock_corrections TO evaluator;
