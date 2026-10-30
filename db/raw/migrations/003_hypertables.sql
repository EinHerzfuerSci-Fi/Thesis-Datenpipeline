CREATE TABLE raw_messages (
    id bigint GENERATED ALWAYS AS IDENTITY,
    ts_received timestamptz NOT NULL,
    source source_t NOT NULL,
    topic text NULL,
    device_id device_id_t NULL,
    import_id bigint NULL REFERENCES imports,
    line_no integer NULL CHECK (line_no >= 1),
    mqtt_dup boolean NULL,
    mqtt_retained boolean NULL,
    payload text NOT NULL,
    decode_note text NULL,

    PRIMARY KEY (id, ts_received),

    CONSTRAINT raw_messages_source_fields CHECK (
        (source = 'mqtt'
            AND topic IS NOT NULL
            AND import_id IS NULL
            AND line_no IS NULL)
        OR (source = 'sd'
            AND topic IS NULL
            AND import_id IS NOT NULL
            AND line_no IS NOT NULL
            AND mqtt_dup IS NULL
            AND mqtt_retained IS NULL)
    )
) WITH (
    tsdb.hypertable,
    tsdb.partition_column = 'ts_received',
    tsdb.chunk_interval = '1 day',
    tsdb.columnstore = false
);

CREATE INDEX raw_messages_device_ts ON raw_messages (device_id, ts_received DESC);
CREATE INDEX raw_messages_import ON raw_messages (import_id);

CREATE TABLE raw_processing (
    raw_id bigint NOT NULL,
    ts_received timestamptz NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    processor_version text NOT NULL,
    result text NOT NULL
        CHECK (result IN ('ok', 'duplicate', 'conflict', 'error', 'superseded', 'ignored')),
    error_stage text NULL CHECK (error_stage IN ('json', 'schema', 'mapping', 'db')),
    error_code text NULL,
    error text NULL,
    kind text NULL,
    schema_version smallint NULL CHECK (schema_version >= 1),
    device_id device_id_t NULL,
    source source_t NOT NULL,
    boot_id integer NULL CHECK (boot_id >= 0),
    run_id integer NULL CHECK (run_id >= 0),
    seq integer NULL CHECK (seq >= 0),
    record_uuid uuid NULL,
    duplicate_of bigint NULL,

    PRIMARY KEY (raw_id, ts_received),

    -- Fehlerangaben genau bei result = 'error' (docs/plan-processor.md, P8).
    CONSTRAINT raw_processing_error_fields CHECK (
        (result = 'error') = (error_stage IS NOT NULL)
        AND (result = 'error') = (error_code IS NOT NULL)
        AND (result = 'error') = (error IS NOT NULL)
    ),

    CONSTRAINT raw_processing_duplicate_of CHECK (
        (duplicate_of IS NOT NULL) = (result IN ('duplicate', 'conflict'))
    ),

    CONSTRAINT raw_processing_duplicate_of_not_self CHECK (duplicate_of <> raw_id)
) WITH (
    tsdb.hypertable,
    tsdb.partition_column = 'ts_received',
    tsdb.chunk_interval = '1 day',
    tsdb.columnstore = false
);

-- Suche nach der ersten Kopie eines Datensatzes, je Schlüsselform ein Index über die
-- ersten Kopien (docs/plan-processor.md, 5.5). Ohne Zeitspalte: Die Untergrenze für
-- ts_received schließt alte Chunks aus, der Index gilt je Chunk.
CREATE INDEX raw_processing_first_data
    ON raw_processing (device_id, run_id, seq, source)
    WHERE kind = 'data' AND result IN ('ok', 'superseded');

CREATE INDEX raw_processing_first_boot
    ON raw_processing (device_id, boot_id, kind, seq, source)
    WHERE kind <> 'data' AND seq IS NOT NULL AND result IN ('ok', 'superseded');

CREATE INDEX raw_processing_first_uuid
    ON raw_processing (kind, record_uuid)
    WHERE record_uuid IS NOT NULL AND result IN ('ok', 'superseded');

CREATE FUNCTION raw_processing_check_raw() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM raw_messages
        WHERE id = NEW.raw_id AND ts_received = NEW.ts_received
    ) THEN
        RAISE EXCEPTION 'raw_processing: raw_messages (%, %) existiert nicht',
            NEW.raw_id, NEW.ts_received
            USING ERRCODE = 'foreign_key_violation';
    END IF;

    IF NEW.duplicate_of IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM raw_messages WHERE id = NEW.duplicate_of) THEN
        RAISE EXCEPTION 'raw_processing: duplicate_of % existiert nicht in raw_messages',
            NEW.duplicate_of
            USING ERRCODE = 'foreign_key_violation';
    END IF;

    RETURN NEW;
END
$$;

COMMENT ON FUNCTION raw_processing_check_raw() IS
    'Ersatz für den FK auf raw_messages, den TimescaleDB zwischen Hypertables nicht kennt '
    '(ADR 0003, B5). Prüft nur die Existenz; die Semantik prüft processing_anomalies.';

CREATE TRIGGER raw_processing_check_raw
    BEFORE INSERT ON raw_processing
    FOR EACH ROW EXECUTE FUNCTION raw_processing_check_raw();

CREATE TABLE measurements (
    device_id device_id_t NOT NULL,
    boot_id integer NOT NULL CHECK (boot_id >= 0),
    run_id integer NOT NULL CHECK (run_id >= 0),
    seq integer NOT NULL CHECK (seq >= 0),
    source source_t NOT NULL,
    ts_device timestamptz NOT NULL,
    ts_device_reported timestamptz NULL,
    ts_quality ts_quality_t NOT NULL,
    uptime_ms bigint NOT NULL CHECK (uptime_ms >= 0),
    ts_received timestamptz NOT NULL,

    dht22_t_c double precision NULL CHECK (dht22_t_c BETWEEN -40 AND 80),
    dht22_rh double precision NULL CHECK (dht22_rh BETWEEN 0 AND 1),
    ds18b20_t_c double precision NULL CHECK (ds18b20_t_c BETWEEN -55 AND 125),

    PRIMARY KEY (device_id, run_id, seq, source, ts_device),
    FOREIGN KEY (device_id, boot_id) REFERENCES boots,
    FOREIGN KEY (device_id, run_id) REFERENCES runs,

    CONSTRAINT measurements_ts_quality_matches_reported CHECK (
        (ts_quality = 'synced') = (ts_device_reported IS NOT NULL)
    )
) WITH (
    tsdb.hypertable,
    tsdb.partition_column = 'ts_device',
    tsdb.chunk_interval = '1 day',
    tsdb.columnstore = false
);

CREATE TABLE tcs_captures (
    device_id device_id_t NOT NULL,
    boot_id integer NOT NULL CHECK (boot_id >= 0),
    run_id integer NOT NULL CHECK (run_id >= 0),
    seq integer NOT NULL CHECK (seq >= 0),
    source source_t NOT NULL,
    ts_device timestamptz NOT NULL,
    ts_device_reported timestamptz NULL,
    ts_quality ts_quality_t NOT NULL,
    uptime_ms bigint NOT NULL CHECK (uptime_ms >= 0),
    ts_received timestamptz NOT NULL,

    capture_idx smallint NOT NULL CHECK (capture_idx >= 0),
    ill text NOT NULL CHECK (ill IN ('dark', 'nir', 'blue', 'vis')),
    gated boolean NOT NULL,
    led_nir double precision NOT NULL CHECK (led_nir BETWEEN 0 AND 1),
    led_blue double precision NOT NULL CHECK (led_blue BETWEEN 0 AND 1),
    led_vis double precision NOT NULL CHECK (led_vis BETWEEN 0 AND 1),
    dt_ms integer NOT NULL,
    gain smallint NOT NULL CHECK (gain BETWEEN 0 AND 12),
    atime smallint NOT NULL CHECK (atime BETWEEN 0 AND 255),
    astep integer NOT NULL CHECK (astep BETWEEN 0 AND 65534),

    f1 integer NOT NULL CHECK (f1 BETWEEN 0 AND 65535),
    f2 integer NOT NULL CHECK (f2 BETWEEN 0 AND 65535),
    f3 integer NOT NULL CHECK (f3 BETWEEN 0 AND 65535),
    f4 integer NOT NULL CHECK (f4 BETWEEN 0 AND 65535),
    f5 integer NOT NULL CHECK (f5 BETWEEN 0 AND 65535),
    f6 integer NOT NULL CHECK (f6 BETWEEN 0 AND 65535),
    f7 integer NOT NULL CHECK (f7 BETWEEN 0 AND 65535),
    f8 integer NOT NULL CHECK (f8 BETWEEN 0 AND 65535),
    fz integer NOT NULL CHECK (fz BETWEEN 0 AND 65535),
    fy integer NOT NULL CHECK (fy BETWEEN 0 AND 65535),
    fxl integer NOT NULL CHECK (fxl BETWEEN 0 AND 65535),
    nir integer NOT NULL CHECK (nir BETWEEN 0 AND 65535),
    vis integer NOT NULL CHECK (vis BETWEEN 0 AND 65535),
    vis_2 integer NULL CHECK (vis_2 BETWEEN 0 AND 65535),
    vis_3 integer NULL CHECK (vis_3 BETWEEN 0 AND 65535),
    sat boolean NOT NULL,

    lux double precision NULL,
    cct double precision NULL,
    cie_x double precision NULL,
    cie_y double precision NULL,

    PRIMARY KEY (device_id, run_id, seq, capture_idx, source, ts_device),
    FOREIGN KEY (device_id, boot_id) REFERENCES boots,
    FOREIGN KEY (device_id, run_id) REFERENCES runs,

    CONSTRAINT tcs_captures_ts_quality_matches_reported CHECK (
        (ts_quality = 'synced') = (ts_device_reported IS NOT NULL)
    ),

    CONSTRAINT tcs_captures_dark_not_gated CHECK (ill <> 'dark' OR NOT gated)
) WITH (
    tsdb.hypertable,
    tsdb.partition_column = 'ts_device',
    tsdb.chunk_interval = '1 day',
    tsdb.columnstore = false
);

CREATE TABLE telemetry (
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

    mem_free_b integer NOT NULL CHECK (mem_free_b >= 0),
    cpu_temp_c double precision NOT NULL,
    vsys_v double precision NULL,
    wlan_rssi_dbm smallint NULL,
    wlan_ssid text NULL,
    mqtt_state text NOT NULL CHECK (mqtt_state IN ('DISCONNECTED', 'CONNECTED', 'DEGRADED')),
    mqtt_reconnects integer NOT NULL CHECK (mqtt_reconnects >= 0),
    mqtt_pub_ok integer NOT NULL CHECK (mqtt_pub_ok >= 0),
    mqtt_pub_fail integer NOT NULL CHECK (mqtt_pub_fail >= 0),
    sd_state text NOT NULL CHECK (sd_state IN ('DISCONNECTED', 'CONNECTED', 'DEGRADED')),
    buf_fill integer NOT NULL CHECK (buf_fill >= 0),
    buf_cap integer NOT NULL CHECK (buf_cap >= 0),
    ntp_last_up_ms bigint NULL CHECK (ntp_last_up_ms >= 0),
    ntp_last_corr_ms double precision NULL,

    PRIMARY KEY (device_id, boot_id, seq, source, ts_device),
    FOREIGN KEY (device_id, boot_id) REFERENCES boots,
    FOREIGN KEY (device_id, run_id) REFERENCES runs,

    CONSTRAINT telemetry_ts_quality_matches_reported CHECK (
        (ts_quality = 'synced') = (ts_device_reported IS NOT NULL)
    ),

    CONSTRAINT telemetry_wlan_complete CHECK ((wlan_rssi_dbm IS NULL) = (wlan_ssid IS NULL)),

    CONSTRAINT telemetry_ntp_complete CHECK ((ntp_last_up_ms IS NULL) = (ntp_last_corr_ms IS NULL)),

    CONSTRAINT telemetry_ntp_before_snapshot CHECK (ntp_last_up_ms <= uptime_ms),

    CONSTRAINT telemetry_buf_fill_le_cap CHECK (buf_fill <= buf_cap)
) WITH (
    tsdb.hypertable,
    tsdb.partition_column = 'ts_device',
    tsdb.chunk_interval = '30 days',
    tsdb.columnstore = false
);

CREATE INDEX telemetry_device_ts ON telemetry (device_id, ts_device DESC);
