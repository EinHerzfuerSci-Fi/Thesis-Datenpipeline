-- Abgleich MQTT ↔ SD je Boot (docs/adr/0013-abgleich-mqtt-sd.md, docs/plan-abgleich.md 5).
-- Verweise auf die Rohdaten-DB nur über IDs (device_id, boot_id, run_id, import_id).

GRANT USAGE ON SCHEMA public TO evaluator, grafana_ro;

ALTER DEFAULT PRIVILEGES FOR ROLE migrator IN SCHEMA public
    GRANT SELECT ON TABLES TO evaluator, grafana_ro;


CREATE TABLE source_comparisons (
    -- Aus der Sequenz geholt, bevor die Parquet-Datei geschrieben wird (Plan 4.4).
    comparison_id bigint PRIMARY KEY,
    device_id text NOT NULL CHECK (device_id ~ '^[0-9a-f]{16}$'),
    boot_id integer NOT NULL CHECK (boot_id >= 0),
    -- Datenstand: alle abgeschlossenen Importe mit Zeilen dieses Boots, aufsteigend (C4).
    import_ids bigint[] NOT NULL CHECK (cardinality(import_ids) > 0),
    -- Version der Logik; eine neue Version gleicht alle Boots neu ab.
    analysis_version text NOT NULL,
    -- Stand des Codes (Paketversion + Git), nur zur Nachverfolgung.
    pipeline_version text NOT NULL,
    params jsonb NOT NULL,
    compared_at timestamptz NOT NULL DEFAULT now(),
    status text NOT NULL CHECK (status IN ('ok', 'error')),
    error text NULL,
    -- sd_state: Einstufung aus der Telemetrie; seq_range: Rückfall ohne Telemetrie (C3).
    card_basis text NULL CHECK (card_basis IN ('sd_state', 'seq_range')),
    -- Relativ zu data/exports/; NULL ohne Detailzeilen oder bei error.
    detail_path text NULL,

    CONSTRAINT source_comparisons_error CHECK ((status = 'error') = (error IS NOT NULL)),
    CONSTRAINT source_comparisons_basis CHECK ((status = 'ok') = (card_basis IS NOT NULL))
);

CREATE SEQUENCE source_comparisons_id_seq OWNED BY source_comparisons.comparison_id;

-- Ein gültiges Ergebnis je Boot, Version und Datenstand.
CREATE UNIQUE INDEX source_comparisons_state
    ON source_comparisons (device_id, boot_id, analysis_version, import_ids)
    WHERE status = 'ok';

CREATE INDEX source_comparisons_boot
    ON source_comparisons (device_id, boot_id, compared_at DESC);

COMMENT ON TABLE source_comparisons IS
    'Ein Abgleich MQTT ↔ SD eines Boots (ADR 0013); ältere Ergebnisse bleiben stehen.';


CREATE TABLE source_comparison_tables (
    comparison_id bigint NOT NULL REFERENCES source_comparisons,
    table_name text NOT NULL CHECK (table_name IN (
        'measurements', 'tcs_captures', 'telemetry', 'logs', 'errors', 'command_acks',
        'runs', 'boots'
    )),
    -- Nur measurements und tcs_captures: Zahlen je Messreihe.
    run_id integer NULL CHECK (run_id >= 0),

    n_both integer NOT NULL CHECK (n_both >= 0),
    -- Nur über MQTT, eingestuft nach dem Kartenfenster (C3).
    n_mqtt_only_expected integer NOT NULL CHECK (n_mqtt_only_expected >= 0),
    n_mqtt_only_uncertain integer NOT NULL CHECK (n_mqtt_only_uncertain >= 0),
    n_mqtt_only_no_card integer NOT NULL CHECK (n_mqtt_only_no_card >= 0),
    n_sd_only integer NOT NULL CHECK (n_sd_only >= 0),
    -- Auffälligkeit: SD-Kopie in einer Zeit, in der laut sd_state keine Karte steckte.
    n_sd_only_no_card integer NOT NULL CHECK (n_sd_only_no_card >= 0),
    -- Auf beiden Wegen, mindestens eine Spalte verschieden.
    n_differing integer NOT NULL CHECK (n_differing >= 0),
    differing_columns jsonb NOT NULL DEFAULT '{}',

    -- Sollbereich 0 … n_data − 1 (O3), nur measurements mit Ende der Messreihe.
    n_data integer NULL CHECK (n_data >= 0),
    n_missing_both integer NULL CHECK (n_missing_both >= 0),
    n_beyond_n_data integer NULL CHECK (n_beyond_n_data >= 0),

    CONSTRAINT source_comparison_tables_run_scope CHECK (
        (table_name IN ('measurements', 'tcs_captures')) = (run_id IS NOT NULL)
    ),
    CONSTRAINT source_comparison_tables_target CHECK (
        (n_data IS NULL OR table_name = 'measurements')
        AND (n_data IS NULL) = (n_missing_both IS NULL)
        AND (n_data IS NULL) = (n_beyond_n_data IS NULL)
    ),
    CONSTRAINT source_comparison_tables_unique
        UNIQUE NULLS NOT DISTINCT (comparison_id, table_name, run_id)
);

COMMENT ON TABLE source_comparison_tables IS
    'Zahlen eines Abgleichs je Tabelle (und Messreihe); Details als Parquet (ADR 0013, D).';


-- Neuestes Ergebnis je Boot, gleich welcher Version oder welchen Status; für Grafana.
CREATE VIEW source_comparison_latest AS
SELECT DISTINCT ON (device_id, boot_id) *
FROM source_comparisons
ORDER BY device_id, boot_id, compared_at DESC, comparison_id DESC;

-- Summen je Abgleich über alle Tabellen; für Grafana.
CREATE VIEW source_comparison_totals AS
SELECT c.comparison_id, c.device_id, c.boot_id, c.compared_at, c.analysis_version,
       c.status, c.card_basis, c.import_ids,
       coalesce(sum(t.n_both), 0)::bigint AS n_both,
       coalesce(sum(t.n_mqtt_only_expected), 0)::bigint AS n_mqtt_only_expected,
       coalesce(sum(t.n_mqtt_only_uncertain), 0)::bigint AS n_mqtt_only_uncertain,
       coalesce(sum(t.n_mqtt_only_no_card), 0)::bigint AS n_mqtt_only_no_card,
       coalesce(sum(t.n_sd_only), 0)::bigint AS n_sd_only,
       coalesce(sum(t.n_sd_only_no_card), 0)::bigint AS n_sd_only_no_card,
       coalesce(sum(t.n_differing), 0)::bigint AS n_differing,
       sum(t.n_missing_both)::bigint AS n_missing_both
FROM source_comparisons c
LEFT JOIN source_comparison_tables t USING (comparison_id)
GROUP BY c.comparison_id;


GRANT INSERT ON source_comparisons, source_comparison_tables TO evaluator;
GRANT USAGE ON SEQUENCE source_comparisons_id_seq TO evaluator;
