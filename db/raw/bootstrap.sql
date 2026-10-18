CREATE EXTENSION IF NOT EXISTS timescaledb;

DO $$
DECLARE
    role_name text;
BEGIN
    FOREACH role_name IN ARRAY ARRAY['migrator', 'ingestor', 'processor', 'evaluator', 'grafana_ro', 'cmd_bridge'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('CREATE ROLE %I LOGIN', role_name);
        END IF;
        EXECUTE format(
            'ALTER ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS',
            role_name
        );
    END LOOP;
END
$$;

DO $$
BEGIN
    EXECUTE format('ALTER DATABASE %I OWNER TO migrator', current_database());
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO ingestor, processor, evaluator, grafana_ro, cmd_bridge',
        current_database()
    );
END
$$;
