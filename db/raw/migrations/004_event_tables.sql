CREATE TABLE alerts (
    device_id device_id_t NOT NULL,
    boot_id integer NOT NULL CHECK (boot_id >= 0),
    run_id integer NULL CHECK (run_id >= 0),
    seq integer NOT NULL CHECK (seq >= 0),
    source source_t NOT NULL,
    ts_device timestamptz NOT NULL,
    ts_device_reported timestamptz NULL,
    ts_quality ts_quality_t NOT NULL,
    uptime_ms bigint NOT NULL CHECK (uptime_ms >= 0),
    ts_received timestamptz NOT NULL,

    alert_id text NOT NULL CHECK (alert_id IN ('temp_high', 'temp_low', 'humidity_high')),
    state text NOT NULL CHECK (state IN ('raised', 'cleared')),
    src text NOT NULL,
    val double precision NULL,
    thr double precision NULL,
    sev text NOT NULL CHECK (sev IN ('warn', 'crit')),
    ref_seq integer NULL CHECK (ref_seq >= 0),

    PRIMARY KEY (device_id, boot_id, seq, source),
    FOREIGN KEY (device_id, boot_id) REFERENCES boots,
    FOREIGN KEY (device_id, run_id) REFERENCES runs,

    CONSTRAINT alerts_ts_quality_matches_reported CHECK (
        (ts_quality = 'synced') = (ts_device_reported IS NOT NULL)
    ),

    CONSTRAINT alerts_val_needs_thr CHECK (val IS NULL OR thr IS NOT NULL),

    CONSTRAINT alerts_ref_seq_in_run CHECK ((run_id IS NULL) = (ref_seq IS NULL))
);

CREATE INDEX alerts_device_alert_ts ON alerts (device_id, alert_id, ts_device DESC);

CREATE TABLE errors (
    device_id device_id_t NOT NULL,
    boot_id integer NOT NULL CHECK (boot_id >= 0),
    run_id integer NULL CHECK (run_id >= 0),
    seq integer NOT NULL CHECK (seq >= 0),
    source source_t NOT NULL,
    ts_device timestamptz NOT NULL,
    ts_device_reported timestamptz NULL,
    ts_quality ts_quality_t NOT NULL,
    uptime_ms bigint NOT NULL CHECK (uptime_ms >= 0),
    ts_received timestamptz NOT NULL,

    module text NOT NULL,
    reason text NOT NULL,
    code integer NOT NULL,
    module_state text NULL,

    PRIMARY KEY (device_id, boot_id, seq, source),
    FOREIGN KEY (device_id, boot_id) REFERENCES boots,
    FOREIGN KEY (device_id, run_id) REFERENCES runs,

    CONSTRAINT errors_ts_quality_matches_reported CHECK (
        (ts_quality = 'synced') = (ts_device_reported IS NOT NULL)
    )
);

CREATE INDEX errors_device_ts ON errors (device_id, ts_device DESC);

CREATE TABLE logs (
    device_id device_id_t NOT NULL,
    boot_id integer NOT NULL CHECK (boot_id >= 0),
    run_id integer NULL CHECK (run_id >= 0),
    seq integer NOT NULL CHECK (seq >= 0),
    source source_t NOT NULL,
    ts_device timestamptz NOT NULL,
    ts_device_reported timestamptz NULL,
    ts_quality ts_quality_t NOT NULL,
    uptime_ms bigint NOT NULL CHECK (uptime_ms >= 0),
    ts_received timestamptz NOT NULL,

    level text NOT NULL CHECK (level IN ('debug', 'info', 'warn', 'error')),
    module text NOT NULL,
    message text NOT NULL,
    context jsonb NULL,

    PRIMARY KEY (device_id, boot_id, seq, source),
    FOREIGN KEY (device_id, boot_id) REFERENCES boots,
    FOREIGN KEY (device_id, run_id) REFERENCES runs,

    CONSTRAINT logs_ts_quality_matches_reported CHECK (
        (ts_quality = 'synced') = (ts_device_reported IS NOT NULL)
    )
);

CREATE INDEX logs_device_ts ON logs (device_id, ts_device DESC);

CREATE TABLE commands (
    cmd_id uuid PRIMARY KEY,
    target_device_id device_id_t NULL,
    action text NOT NULL CHECK (action IN ('start', 'stop')),
    dur_s integer NULL CHECK (dur_s > 0),
    session_id uuid NULL REFERENCES sessions,
    profile text NULL,
    run_id integer NULL CHECK (run_id >= 0),
    ts_sent timestamptz NOT NULL,
    ts_received timestamptz NOT NULL,

    CONSTRAINT commands_action_fields CHECK (
        (action = 'start' AND run_id IS NULL)
        OR (action = 'stop' AND run_id IS NOT NULL AND dur_s IS NULL AND session_id IS NULL
            AND profile IS NULL)
    )
);

CREATE TABLE command_acks (
    device_id device_id_t NOT NULL,
    boot_id integer NOT NULL CHECK (boot_id >= 0),
    run_id integer NULL CHECK (run_id >= 0),
    seq integer NOT NULL CHECK (seq >= 0),
    source source_t NOT NULL,
    ts_device timestamptz NOT NULL,
    ts_device_reported timestamptz NULL,
    ts_quality ts_quality_t NOT NULL,
    uptime_ms bigint NOT NULL CHECK (uptime_ms >= 0),
    ts_received timestamptz NOT NULL,

    cmd_id uuid NOT NULL,
    result text NOT NULL CHECK (result IN ('ok', 'rejected', 'error')),
    message text NULL,

    PRIMARY KEY (device_id, boot_id, seq, source),
    UNIQUE (cmd_id, device_id, source),
    FOREIGN KEY (device_id, boot_id) REFERENCES boots,
    FOREIGN KEY (device_id, run_id) REFERENCES runs,

    CONSTRAINT command_acks_ts_quality_matches_reported CHECK (
        (ts_quality = 'synced') = (ts_device_reported IS NOT NULL)
    )
);

CREATE TABLE device_status (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    device_id device_id_t NOT NULL REFERENCES devices,
    status text NOT NULL CHECK (status IN ('online', 'offline')),
    ts_received timestamptz NOT NULL,
    mqtt_retained boolean NOT NULL
);

CREATE INDEX device_status_device_ts ON device_status (device_id, ts_received DESC);

CREATE TABLE annotations (
    annotation_id uuid PRIMARY KEY,
    ts timestamptz NOT NULL,
    note text NOT NULL,
    device_id device_id_t NULL REFERENCES devices,
    run_id integer NULL CHECK (run_id >= 0),
    session_id uuid NULL REFERENCES sessions,
    ts_received timestamptz NOT NULL,

    CONSTRAINT annotations_run_needs_device CHECK (run_id IS NULL OR device_id IS NOT NULL)
);

CREATE TABLE clock_corrections (
    device_id device_id_t NOT NULL,
    boot_id integer NOT NULL,
    up_from_ms bigint NOT NULL CHECK (up_from_ms >= 0),
    up_to_ms bigint NULL,
    offset_ms double precision NOT NULL,
    drift_ppm double precision NULL,
    uncertainty_ms double precision NOT NULL CHECK (uncertainty_ms >= 0),
    correction_version integer NOT NULL CHECK (correction_version > 0),
    analysis_version text NOT NULL,
    computed_at timestamptz NOT NULL DEFAULT now(),

    PRIMARY KEY (device_id, boot_id, correction_version, up_from_ms),
    FOREIGN KEY (device_id, boot_id) REFERENCES boots,

    CONSTRAINT clock_corrections_range CHECK (up_to_ms > up_from_ms)
);
