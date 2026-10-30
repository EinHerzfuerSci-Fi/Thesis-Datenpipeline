CREATE TABLE devices (
    device_id device_id_t PRIMARY KEY,
    first_seen timestamptz NOT NULL
);

CREATE TABLE device_notes (
    device_id device_id_t PRIMARY KEY,
    hardware_rev text NULL,
    notes text NULL
);

CREATE TABLE boots (
    device_id device_id_t NOT NULL REFERENCES devices,
    boot_id integer NOT NULL CHECK (boot_id >= 0),
    is_placeholder boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL,
    ts_anchor timestamptz NOT NULL,

    fw text NULL,
    device_name text NULL,
    reset_cause text NULL,

    has_ds18b20 boolean NULL,
    has_dht22 boolean NULL,
    has_tcs3448 boolean NULL,
    ds18b20_rom text NULL
        CONSTRAINT boots_ds18b20_rom_format CHECK (ds18b20_rom ~ '^[0-9a-f]{16}$'),
    ds18b20_resolution_bits smallint NULL CHECK (ds18b20_resolution_bits BETWEEN 9 AND 12),
    tcs_smux_mode smallint NULL,
    tcs_agc boolean NULL,

    led_nir_peak_nm smallint NULL CHECK (led_nir_peak_nm > 0),
    led_blue_peak_nm smallint NULL CHECK (led_blue_peak_nm > 0),
    led_vis_peak_nm smallint NULL CHECK (led_vis_peak_nm IS NULL),
    led_nir_pin smallint NULL CHECK (led_nir_pin >= 0),
    led_blue_pin smallint NULL CHECK (led_blue_pin >= 0),
    led_vis_pin smallint NULL CHECK (led_vis_pin >= 0),

    pio_hz integer NULL CHECK (pio_hz > 0),
    pio_prog text NULL,
    pwm_hz integer NULL CHECK (pwm_hz > 0),
    pwm_sync boolean NULL,
    sd_total_b bigint NULL CHECK (sd_total_b >= 0),
    sd_free_b bigint NULL CHECK (sd_free_b >= 0),

    ts_device timestamptz NULL,
    ts_device_reported timestamptz NULL,
    ts_quality ts_quality_t NULL,
    uptime_ms bigint NULL CHECK (uptime_ms >= 0),
    ts_received timestamptz NULL,
    source source_t NULL,

    PRIMARY KEY (device_id, boot_id),

    CONSTRAINT boots_sd_free_le_total CHECK (sd_free_b <= sd_total_b),

    CONSTRAINT boots_ts_quality_matches_reported CHECK (
        (ts_quality = 'synced') = (ts_device_reported IS NOT NULL)
    ),

    CONSTRAINT boots_info_complete CHECK (
        is_placeholder
        OR (fw IS NOT NULL
            AND ts_device IS NOT NULL
            AND ts_quality IS NOT NULL
            AND uptime_ms IS NOT NULL
            AND ts_received IS NOT NULL
            AND source IS NOT NULL)
    )
);

CREATE TABLE sessions (
    session_id uuid PRIMARY KEY,
    is_placeholder boolean NOT NULL DEFAULT false,
    title text NULL,
    variety text NULL
        CONSTRAINT sessions_variety_values
        CHECK (variety IN ('normal', 'calibration', 'functional', 'flowrate')),
    created_at timestamptz NULL,
    ts_received timestamptz NOT NULL,

    CONSTRAINT sessions_info_complete CHECK (
        is_placeholder
        OR (title IS NOT NULL AND variety IS NOT NULL AND created_at IS NOT NULL)
    )
);

CREATE TABLE runs (
    device_id device_id_t NOT NULL,
    run_id integer NOT NULL CHECK (run_id >= 0),
    boot_id integer NOT NULL,
    session_id uuid NULL REFERENCES sessions,
    is_placeholder boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL,

    planned_duration_s integer NULL CHECK (planned_duration_s > 0),
    start_cmd_id uuid NULL,
    ts_start timestamptz NULL,
    ts_quality_start ts_quality_t NULL,
    uptime_start_ms bigint NULL CHECK (uptime_start_ms >= 0),
    seq_start integer NULL CHECK (seq_start >= 0),
    profile text NULL,
    sample_interval_ms integer NULL CHECK (sample_interval_ms > 0),
    gain_mode text NULL CHECK (gain_mode IN ('fixed', 'ams', 'dark')),
    gain_stages smallint[] NULL
        CONSTRAINT runs_gain_stages_values
        CHECK (0 <= ALL (gain_stages) AND 12 >= ALL (gain_stages)),

    stop_cmd_id uuid NULL,
    ts_end timestamptz NULL,
    ts_quality_end ts_quality_t NULL,
    uptime_end_ms bigint NULL CHECK (uptime_end_ms >= 0),
    seq_end integer NULL CHECK (seq_end >= 0),
    n_data integer NULL CHECK (n_data >= 0),

    state text NOT NULL DEFAULT 'running',
    end_reason text NULL,
    sd_imported_at timestamptz NULL,

    PRIMARY KEY (device_id, run_id),
    FOREIGN KEY (device_id, boot_id) REFERENCES boots,

    CONSTRAINT runs_state_end_reason CHECK (
        (state = 'running' AND end_reason IS NULL)
        OR (state = 'finished' AND end_reason IN ('duration', 'manual', 'error'))
    ),

    CONSTRAINT runs_start_complete CHECK (
        is_placeholder
        OR (ts_start IS NOT NULL
            AND ts_quality_start IS NOT NULL
            AND uptime_start_ms IS NOT NULL
            AND seq_start IS NOT NULL
            AND profile IS NOT NULL
            AND sample_interval_ms IS NOT NULL
            AND gain_mode IS NOT NULL)
    ),

    CONSTRAINT runs_gain_stages_mode CHECK (
        gain_mode IS NULL OR (gain_mode = 'fixed') = (gain_stages IS NULL)
    ),

    CONSTRAINT runs_end_complete CHECK (
        state <> 'finished'
        OR (ts_end IS NOT NULL
            AND ts_quality_end IS NOT NULL
            AND uptime_end_ms IS NOT NULL
            AND seq_end IS NOT NULL
            AND n_data IS NOT NULL)
    ),

    CONSTRAINT runs_end_after_start CHECK (uptime_end_ms >= uptime_start_ms),

    CONSTRAINT runs_seq_end_after_start CHECK (seq_end > seq_start),

    CONSTRAINT runs_running_without_end CHECK (
        state <> 'running'
        OR (stop_cmd_id IS NULL
            AND ts_end IS NULL
            AND ts_quality_end IS NULL
            AND uptime_end_ms IS NULL
            AND seq_end IS NULL
            AND n_data IS NULL)
    )
);

CREATE TABLE run_captures (
    device_id device_id_t NOT NULL,
    run_id integer NOT NULL,
    capture_idx smallint NOT NULL CHECK (capture_idx >= 0),
    ill text NOT NULL CHECK (ill IN ('dark', 'nir', 'blue', 'vis')),
    gap_ms integer NOT NULL CHECK (gap_ms >= 0),
    settle_ms integer NOT NULL CHECK (settle_ms >= 0),
    delay_ms integer NOT NULL CHECK (delay_ms >= 0),
    on_ms integer NOT NULL CHECK (on_ms >= 0),
    gated boolean NOT NULL GENERATED ALWAYS AS (delay_ms > 0) STORED,

    PRIMARY KEY (device_id, run_id, capture_idx),
    FOREIGN KEY (device_id, run_id) REFERENCES runs,

    CONSTRAINT run_captures_timing CHECK (
        CASE
            WHEN ill = 'dark' THEN settle_ms = 0 AND delay_ms = 0 AND on_ms = 0
            WHEN delay_ms > 0 THEN settle_ms > 0 AND on_ms = 0
            ELSE on_ms > 0
        END
    )
);

CREATE UNIQUE INDEX run_captures_one_dark ON run_captures (device_id, run_id)
    WHERE ill = 'dark';

CREATE TABLE run_notes (
    device_id device_id_t NOT NULL,
    run_id integer NOT NULL CHECK (run_id >= 0),
    notes text NOT NULL,

    PRIMARY KEY (device_id, run_id)
);

CREATE TABLE run_events (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    device_id device_id_t NOT NULL,
    run_id integer NOT NULL,
    ts timestamptz NOT NULL,
    old_state text NULL CHECK (old_state IN ('running', 'finished')),
    new_state text NOT NULL CHECK (new_state IN ('running', 'finished')),
    trigger text NOT NULL CHECK (trigger IN ('run_start', 'run_end', 'sd_import')),
    source source_t NOT NULL,
    detail text NULL,

    FOREIGN KEY (device_id, run_id) REFERENCES runs,

    CONSTRAINT run_events_created_by_start CHECK (old_state IS NOT NULL OR trigger = 'run_start'),

    CONSTRAINT run_events_sd_import_from_sd CHECK (trigger <> 'sd_import' OR source = 'sd')
);

CREATE INDEX run_events_run_ts ON run_events (device_id, run_id, ts);

CREATE TABLE run_tags (
    tag_id uuid PRIMARY KEY,
    device_id device_id_t NOT NULL,
    run_id integer NOT NULL CHECK (run_id >= 0),
    key text NOT NULL,
    value text NULL,
    ts timestamptz NOT NULL,
    ts_received timestamptz NOT NULL
);

CREATE INDEX run_tags_run_key_ts ON run_tags (device_id, run_id, key, ts DESC);

CREATE TABLE imports (
    import_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_hash text NOT NULL UNIQUE
        CONSTRAINT imports_file_hash_format CHECK (file_hash ~ '^[0-9a-f]{64}$'),
    file_name text NOT NULL,
    archive_path text NOT NULL,
    imported_at timestamptz NOT NULL DEFAULT now(),
    status text NOT NULL CHECK (status IN ('landed', 'complete', 'incomplete', 'failed')),
    lines_total integer NOT NULL DEFAULT 0 CHECK (lines_total >= 0),
    error text NULL,

    CONSTRAINT imports_error_when_failed CHECK ((status = 'failed') = (error IS NOT NULL))
);

CREATE TABLE ingest_events (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ts timestamptz NOT NULL DEFAULT now(),
    ingest_run_id uuid NOT NULL,
    event text NOT NULL CHECK (event IN ('start', 'stop', 'connected', 'disconnected')),
    reason text NULL,
    session_present boolean NULL,

    CONSTRAINT ingest_events_session_present_when_connected
        CHECK ((event = 'connected') = (session_present IS NOT NULL))
);
