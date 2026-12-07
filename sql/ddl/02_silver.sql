-- Silver: tablas tipadas y la vista con las reglas de validación compartidas por
-- sql/silver/10_eventos.sql y sql/silver/11_eventos_rechazados.sql.

-- Secuencia de cambios: cada alta o modificación en una tabla conformada de silver toma
-- un número nuevo; gold lee incrementalmente por ese número.
CREATE SEQUENCE IF NOT EXISTS silver.cambios_seq;

CREATE TABLE IF NOT EXISTS silver.eventos (
    row_idx       bigint PRIMARY KEY,
    silver_id     bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    bronze_id     bigint      NOT NULL UNIQUE,
    fuente        text        NOT NULL,
    event_time    timestamptz NOT NULL,
    event_type    text        NOT NULL,
    product_id    bigint      NOT NULL,
    category_id   bigint      NOT NULL,
    category_code text,
    brand         text,
    price         numeric(10,2) NOT NULL,
    user_id       bigint      NOT NULL,
    user_session  uuid        NOT NULL,
    extraido_en   timestamptz,
    run_id        uuid,
    cargado_en    timestamptz NOT NULL DEFAULT now(),
    -- Doble clic: mismo usuario/sesión, producto, acción y milisegundo. El índice único lo
    -- detecta aunque los dos clics lleguen en micro-lotes distintos.
    CONSTRAINT uq_silver_eventos_doble_clic UNIQUE (user_session, product_id, event_type, event_time)
);

CREATE TABLE IF NOT EXISTS silver.eventos_rechazados (
    bronze_id      bigint PRIMARY KEY,   -- cada fila rechazada conserva su id propio
    row_idx        bigint,
    motivo         text        NOT NULL,
    fuente         text,
    archivo_origen text,
    datos          jsonb,                -- la fila de bronze completa, para diagnóstico
    run_id         uuid,
    rechazado_en   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_silver_rechazados_motivo ON silver.eventos_rechazados (motivo);

CREATE TABLE IF NOT EXISTS silver.categorias (
    category_id    bigint PRIMARY KEY,
    category_code  text,
    nivel_1        text   NOT NULL,
    nivel_2        text,
    nivel_3        text,
    version_id     bigint NOT NULL,
    actualizado_en timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_silver_categorias_version ON silver.categorias (version_id);

CREATE TABLE IF NOT EXISTS silver.productos (
    product_id       bigint PRIMARY KEY,
    category_id      bigint NOT NULL,
    brand            text,
    ultimo_precio    numeric(10,2),
    visto_ultima_vez timestamptz,
    version_id       bigint NOT NULL,
    actualizado_en   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_silver_productos_version ON silver.productos (version_id);

CREATE TABLE IF NOT EXISTS silver.usuarios (
    user_id        bigint PRIMARY KEY,
    primer_evento  timestamptz NOT NULL,
    ultimo_evento  timestamptz NOT NULL,
    version_id     bigint NOT NULL,
    actualizado_en timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_silver_usuarios_version ON silver.usuarios (version_id);

-- Reglas de validación: un motivo de rechazo por fila (NULL = válida) y las columnas ya
-- tipadas, que solo se calculan cuando la fila es válida (así un texto mal formado nunca
-- rompe un CAST). Las reglas se evalúan en orden; gana la primera que aplica.
--
-- Es una función sobre un rango de bronze_id (desde, hasta] y no una vista: como vista,
-- PostgreSQL la "aplana" y repite el CASE completo (con sus expresiones regulares) en cada
-- columna tipada, ~10 veces por fila; con 3.6 M filas eso tardaba decenas de minutos. Aquí
-- el rango se filtra primero y el CTE MATERIALIZED calcula el motivo una sola vez por fila.
DROP VIEW IF EXISTS silver.v_bronze_validado;
CREATE OR REPLACE FUNCTION silver.f_bronze_validado(p_desde bigint, p_hasta bigint)
RETURNS TABLE (
    bronze_id bigint, row_idx bigint, fuente text, archivo_origen text, motivo text,
    event_time timestamptz, event_type text, product_id bigint, category_id bigint,
    category_code text, brand text, price numeric, user_id bigint, user_session uuid,
    extraido_en timestamptz
)
LANGUAGE sql STABLE AS $fn$
WITH base AS MATERIALIZED (
    SELECT b.bronze_id, b.row_idx, b.fuente, b.archivo_origen, b.payload_invalido,
           btrim(b.event_time)          AS t_event_time,
           lower(btrim(b.event_type))   AS t_event_type,
           btrim(b.product_id)          AS t_product_id,
           btrim(b.category_id)         AS t_category_id,
           nullif(btrim(b.category_code), '') AS t_category_code,
           nullif(btrim(b.brand), '')         AS t_brand,
           btrim(b.price)               AS t_price,
           btrim(b.user_id)             AS t_user_id,
           btrim(b.user_session)        AS t_user_session,
           b.extraido_en
    FROM bronze.eventos_raw b
    WHERE b.bronze_id > p_desde AND b.bronze_id <= p_hasta
), reglas AS MATERIALIZED (
    SELECT base.*,
        CASE
            WHEN payload_invalido THEN 'payload_invalido'
            WHEN row_idx IS NULL
              OR nullif(t_event_time, '')   IS NULL
              OR nullif(t_event_type, '')   IS NULL
              OR nullif(t_product_id, '')   IS NULL
              OR nullif(t_category_id, '')  IS NULL
              OR nullif(t_user_id, '')      IS NULL
              OR nullif(t_user_session, '') IS NULL
              OR nullif(t_price, '')        IS NULL
                THEN 'campo_nulo'
            WHEN t_event_type NOT IN ('view', 'cart', 'purchase')
                THEN 'tipo_evento_invalido'
            WHEN t_product_id  !~ '^[0-9]{1,18}$'
              OR t_category_id !~ '^[0-9]{1,19}$'
              OR t_user_id     !~ '^[0-9]{1,18}$'
              OR t_user_session !~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
              OR t_event_time  !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}'
                THEN 'formato_invalido'
            WHEN t_price !~ '^[0-9]{1,8}([.][0-9]+)?$'
                THEN 'precio_invalido'
            WHEN t_price::numeric <= 0 OR t_price::numeric > 100000
                THEN 'precio_invalido'
            WHEN t_event_time::timestamptz <  timestamptz '2019-10-01 00:00:00+00'
              OR t_event_time::timestamptz >= timestamptz '2019-12-01 00:00:00+00'
                THEN 'fecha_fuera_de_rango'
        END AS motivo
    FROM base
)
SELECT bronze_id, row_idx, fuente, archivo_origen, motivo,
       CASE WHEN motivo IS NULL THEN t_event_time::timestamptz END     AS event_time,
       CASE WHEN motivo IS NULL THEN t_event_type END                  AS event_type,
       CASE WHEN motivo IS NULL THEN t_product_id::bigint END          AS product_id,
       CASE WHEN motivo IS NULL THEN t_category_id::numeric::bigint END AS category_id,
       CASE WHEN motivo IS NULL THEN t_category_code END               AS category_code,
       CASE WHEN motivo IS NULL THEN t_brand END                       AS brand,
       CASE WHEN motivo IS NULL THEN round(t_price::numeric, 2) END    AS price,
       CASE WHEN motivo IS NULL THEN t_user_id::bigint END             AS user_id,
       CASE WHEN motivo IS NULL THEN t_user_session::uuid END          AS user_session,
       CASE WHEN motivo IS NULL AND extraido_en ~ '^[0-9]{4}-' THEN extraido_en::timestamptz END AS extraido_en
FROM reglas;
$fn$;
