-- table: silver.eventos
-- depends_on: bronze.eventos_raw
-- checkpoint: bronze.eventos_raw.bronze_id
--
-- Lee las filas nuevas de bronze (bronze_id en el rango desde..hasta), descarta las que
-- tienen motivo de rechazo (silver.f_bronze_validado), tipa y deduplica en dos niveles:
--   (a) por row_idx: el mismo evento llegó dos veces (lote y flujo, o reentrega de Kafka);
--   (b) doble clic: misma sesión, producto, acción y milisegundo con distinto row_idx;
--       se conserva el row_idx menor.
-- ON CONFLICT DO NOTHING cubre la PK (row_idx) y el UNIQUE del doble clic contra lo que ya
-- estaba en silver de corridas anteriores.
-- Parámetros del runner: desde, hasta, run_id. Devuelve (leidas, escritas, rechazadas).
WITH validos AS (
    SELECT *
    FROM silver.f_bronze_validado(%(desde)s, %(hasta)s)
    WHERE motivo IS NULL
), sin_dup_row AS (
    SELECT DISTINCT ON (row_idx) *
    FROM validos
    ORDER BY row_idx, bronze_id
), sin_doble_clic AS (
    SELECT DISTINCT ON (user_session, product_id, event_type, event_time) *
    FROM sin_dup_row
    ORDER BY user_session, product_id, event_type, event_time, row_idx
), ins AS (
    INSERT INTO silver.eventos (row_idx, bronze_id, fuente, event_time, event_type, product_id,
                                category_id, category_code, brand, price, user_id, user_session,
                                extraido_en, run_id)
    SELECT row_idx, bronze_id, fuente, event_time, event_type, product_id,
           category_id, category_code, brand, price, user_id, user_session,
           extraido_en, %(run_id)s::uuid
    FROM sin_doble_clic
    ORDER BY row_idx
    ON CONFLICT DO NOTHING
    RETURNING 1
), leidas AS (
    SELECT count(*) AS n FROM bronze.eventos_raw
    WHERE bronze_id > %(desde)s AND bronze_id <= %(hasta)s
), ya_cargadas AS (
    -- Filas de este rango que ya estaban en silver (solo ocurre con --reprocess). El CTE ve
    -- la tabla ANTES del INSERT, así que no cuenta lo que inserta esta misma sentencia.
    -- No son rechazos: se excluyen del conteo para no inflar la tasa de rechazo (t10).
    SELECT count(*) AS n FROM silver.eventos
    WHERE bronze_id > %(desde)s AND bronze_id <= %(hasta)s
)
SELECT leidas.n                                      AS leidas,
       (SELECT count(*) FROM ins)                    AS escritas,
       leidas.n - (SELECT count(*) FROM ins) - ya_cargadas.n AS rechazadas
FROM leidas, ya_cargadas;
