-- Meta: control incremental y observabilidad.

CREATE TABLE IF NOT EXISTS meta.checkpoints (
    nombre         text PRIMARY KEY,        -- producer_rows | silver.<tabla> | gold.<tabla>
    valor          bigint NOT NULL,
    actualizado_en timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS meta.archivos_procesados (
    archivo      text PRIMARY KEY,          -- ruta relativa dentro de data/landing
    sha256       text,
    filas        bigint NOT NULL,
    run_id       uuid,
    procesado_en timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS meta.run_log (
    id               bigserial PRIMARY KEY,
    run_id           uuid        NOT NULL,
    paso             text        NOT NULL,
    inicio           timestamptz NOT NULL,
    fin              timestamptz,
    duracion_s       numeric(12,3),
    filas_leidas     bigint,
    filas_escritas   bigint,
    filas_rechazadas bigint,
    estado           text        NOT NULL,
    error            text,
    detalle          jsonb
);
CREATE INDEX IF NOT EXISTS ix_run_log_run  ON meta.run_log (run_id);
CREATE INDEX IF NOT EXISTS ix_run_log_paso ON meta.run_log (paso, inicio DESC);

CREATE TABLE IF NOT EXISTS meta.test_results (
    id           bigserial PRIMARY KEY,
    run_id       uuid        NOT NULL,
    prueba       text        NOT NULL,
    descripcion  text,
    severidad    text        NOT NULL,      -- bloqueante | advertencia
    filas_malas  bigint      NOT NULL,
    resultado    text        NOT NULL,      -- OK | FALLA | ADVERTENCIA | ERROR
    muestra      jsonb,
    duracion_s   numeric(10,3),
    ejecutado_en timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_test_results_run ON meta.test_results (run_id);
