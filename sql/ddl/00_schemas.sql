-- Esquemas del almacén en capas. Idempotente: se aplica al inicio de cada corrida.
CREATE SCHEMA IF NOT EXISTS bronze;   -- copia fiel de landing (todo texto, append-only)
CREATE SCHEMA IF NOT EXISTS silver;   -- datos tipados, limpios y conformados
CREATE SCHEMA IF NOT EXISTS gold;     -- modelo estrella y vistas de negocio
CREATE SCHEMA IF NOT EXISTS meta;     -- puntos de control, registro de corridas y pruebas

-- Toda la base trabaja en UTC (la fuente viene en UTC).
DO $$
BEGIN
    EXECUTE format('ALTER DATABASE %I SET timezone TO %L', current_database(), 'UTC');
END
$$;
SET timezone TO 'UTC';
