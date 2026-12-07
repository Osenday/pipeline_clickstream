-- table: gold.fact_eventos
-- depends_on: silver.eventos, gold.dim_producto, gold.dim_usuario, gold.dim_tiempo
-- checkpoint: silver.eventos.silver_id
--
-- Grano: una fila por evento válido (row_idx). Los hechos no se actualizan:
-- ON CONFLICT (row_idx) DO NOTHING hace que reprocesar no cambie nada.
WITH lote AS (
    SELECT *
    FROM silver.eventos
    WHERE silver_id > %(desde)s AND silver_id <= %(hasta)s
), ins AS (
    INSERT INTO gold.fact_eventos (row_idx, tiempo_key, producto_key, usuario_key, sesion_id,
                                   ts_evento, tipo_evento, es_vista, es_carrito, es_compra,
                                   precio, monto_compra, extraido_en, bronze_id, run_id)
    SELECT e.row_idx,
           t.tiempo_key,
           p.producto_key,
           u.usuario_key,
           e.user_session,
           e.event_time,
           e.event_type,
           (e.event_type = 'view')::int,
           (e.event_type = 'cart')::int,
           (e.event_type = 'purchase')::int,
           e.price,
           CASE WHEN e.event_type = 'purchase' THEN e.price ELSE 0 END,
           e.extraido_en,
           e.bronze_id,
           %(run_id)s::uuid
    FROM lote e
    JOIN gold.dim_producto p ON p.product_id = e.product_id
    JOIN gold.dim_usuario  u ON u.user_id    = e.user_id
    JOIN gold.dim_tiempo   t ON t.tiempo_key = to_char(e.event_time AT TIME ZONE 'UTC', 'YYYYMMDDHH24')::int
    ORDER BY e.row_idx
    ON CONFLICT (row_idx) DO NOTHING
    RETURNING 1
)
-- rechazadas = filas de silver que no pudieron entrar (p. ej. sin su dimensión). Las que ya
-- estaban en gold (solo con --reprocess) no cuentan: el CTE ve la tabla antes del INSERT.
SELECT (SELECT count(*) FROM lote)                             AS leidas,
       (SELECT count(*) FROM ins)                              AS escritas,
       (SELECT count(*) FROM lote) - (SELECT count(*) FROM ins)
         - (SELECT count(*) FROM gold.fact_eventos g JOIN lote l USING (row_idx)) AS rechazadas;
