-- Rollen der Ergebnis-DB (docs/adr/0013-abgleich-mqtt-sd.md, Folgen): migrator legt das
-- Schema an, evaluator schreibt die Ergebnisse, grafana_ro liest. Eigener Cluster, die
-- Rollen sind unabhängig von denen der Rohdaten-DB, nur gleich benannt.

DO $$
DECLARE
    role_name text;
BEGIN
    FOREACH role_name IN ARRAY ARRAY['migrator', 'evaluator', 'grafana_ro'] LOOP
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
        'GRANT CONNECT ON DATABASE %I TO evaluator, grafana_ro',
        current_database()
    );
END
$$;

-- Seit PostgreSQL 15 gehört public pg_database_owner, also nach dem Wechsel migrator.
