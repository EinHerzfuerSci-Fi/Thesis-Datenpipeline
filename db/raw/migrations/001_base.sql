CREATE DOMAIN device_id_t AS text
    CONSTRAINT device_id_t_format CHECK (VALUE ~ '^[0-9a-f]{16}$');

COMMENT ON DOMAIN device_id_t IS
    'Hardware-ID des Picos (dev), 16 Hex-Zeichen; identisch mit dem Topic.';


CREATE DOMAIN source_t AS text
    CONSTRAINT source_t_values CHECK (VALUE IN ('mqtt', 'sd'));

COMMENT ON DOMAIN source_t IS
    'Übertragungsweg eines Datensatzes; MQTT- und SD-Kopie liegen nebeneinander.';


CREATE DOMAIN ts_quality_t AS text
    CONSTRAINT ts_quality_t_values CHECK (VALUE IN ('synced', 'estimated'));

COMMENT ON DOMAIN ts_quality_t IS
    'synced: ts vom Pico gesetzt (NTP); estimated: ts war null, ts_device geschätzt.';

GRANT USAGE ON SCHEMA public TO ingestor, processor, evaluator, grafana_ro;

ALTER DEFAULT PRIVILEGES FOR ROLE migrator IN SCHEMA public
    GRANT SELECT ON TABLES TO ingestor, processor, evaluator, grafana_ro;

ALTER DEFAULT PRIVILEGES FOR ROLE migrator IN SCHEMA public
    GRANT USAGE ON SEQUENCES TO ingestor, processor;
