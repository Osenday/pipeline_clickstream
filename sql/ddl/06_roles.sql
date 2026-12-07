-- Rol de solo lectura para Metabase. {{METABASE_RO_PASSWORD}} lo reemplaza ddl.py con el
-- valor de la variable de entorno METABASE_RO_PASSWORD.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'metabase_ro') THEN
        CREATE ROLE metabase_ro LOGIN PASSWORD '{{METABASE_RO_PASSWORD}}';
    END IF;
END
$$;

GRANT USAGE ON SCHEMA gold, meta TO metabase_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO metabase_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA meta TO metabase_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA gold GRANT SELECT ON TABLES TO metabase_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA meta GRANT SELECT ON TABLES TO metabase_ro;
