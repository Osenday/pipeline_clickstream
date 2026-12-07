-- table: silver.eventos_rechazados
-- depends_on: silver.eventos
-- checkpoint: bronze.eventos_raw.bronze_id
--
-- Toda fila del mismo rango de bronze que no quedó en silver.eventos se registra aquí con
-- su motivo. Si la fila pasó las reglas pero no entró, es un duplicado:
--   duplicado_row_idx -> su row_idx ya existe en silver (llegó dos veces)
--   doble_clic        -> otra fila con misma sesión, producto, acción y milisegundo ganó
-- Cada fila rechazada conserva su bronze_id y row_idx, así se rastrea hasta landing.
WITH rango AS (
    SELECT v.bronze_id, v.row_idx, v.motivo, v.fuente, v.archivo_origen
    FROM silver.f_bronze_validado(%(desde)s, %(hasta)s) v
    WHERE NOT EXISTS (SELECT 1 FROM silver.eventos s WHERE s.bronze_id = v.bronze_id)
), ins AS (
    INSERT INTO silver.eventos_rechazados (bronze_id, row_idx, motivo, fuente, archivo_origen,
                                           datos, run_id)
    SELECT r.bronze_id, r.row_idx,
           COALESCE(r.motivo,
                    CASE WHEN EXISTS (SELECT 1 FROM silver.eventos s WHERE s.row_idx = r.row_idx)
                         THEN 'duplicado_row_idx' ELSE 'doble_clic' END),
           r.fuente, r.archivo_origen,
           to_jsonb(b) - 'run_id' - 'ingestado_en',
           %(run_id)s::uuid
    FROM rango r
    JOIN bronze.eventos_raw b ON b.bronze_id = r.bronze_id
    ON CONFLICT (bronze_id) DO NOTHING
    RETURNING 1
)
SELECT (SELECT count(*) FROM bronze.eventos_raw
        WHERE bronze_id > %(desde)s AND bronze_id <= %(hasta)s) AS leidas,
       (SELECT count(*) FROM ins)                                AS escritas,
       0::bigint                                                 AS rechazadas;
