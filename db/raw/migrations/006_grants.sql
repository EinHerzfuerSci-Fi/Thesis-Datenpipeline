-- ingestor (MQTT-Ingestor und SD-Importer): landen nur an ----------------------------

GRANT INSERT ON raw_messages, imports, ingest_events TO ingestor;

-- processor (Verarbeitung): einziger Schreiber der Daten- und Metatabellen -----------

GRANT INSERT ON
    raw_processing,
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
    runs
TO processor;

GRANT UPDATE (
    is_placeholder,
    fw,
    device_name,
    reset_cause,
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
    led_nir_pin,
    led_blue_pin,
    led_vis_pin,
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
) ON boots TO processor;

GRANT UPDATE (
    is_placeholder,
    title,
    variety,
    created_at,
    ts_received
) ON sessions TO processor;

GRANT UPDATE (
    is_placeholder,
    session_id,
    planned_duration_s,
    start_cmd_id,
    ts_start,
    ts_quality_start,
    uptime_start_ms,
    seq_start,
    profile,
    sample_interval_ms,
    capture_sequence,
    capture_settle_ms,
    capture_on_ms,
    gain_mode,
    gain_stages,
    stop_cmd_id,
    ts_end,
    ts_quality_end,
    uptime_end_ms,
    seq_end,
    n_data,
    state,
    end_reason,
    sd_imported_at
) ON runs TO processor;

GRANT UPDATE (status) ON imports TO processor;

-- evaluator (Auswertung) -----------------------------------------------------------

GRANT INSERT, UPDATE, DELETE ON clock_corrections TO evaluator;
