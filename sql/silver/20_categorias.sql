-- table: silver.categorias
-- depends_on: silver.eventos
-- checkpoint: silver.eventos.silver_id
--
-- category_id -> category_code partido en niveles (electronics.audio.headphone).
-- Sin código -> nivel_1 = 'sin_clasificar'. Un código nulo nunca borra uno ya conocido.
-- Solo se actualiza (y toma un version_id nuevo) si el código cambió.
WITH nuevos AS (
    SELECT DISTINCT ON (category_id) category_id, category_code
    FROM silver.eventos
    WHERE silver_id > %(desde)s AND silver_id <= %(hasta)s
    ORDER BY category_id, (category_code IS NULL), silver_id DESC
), prep AS (
    SELECT category_id,
           category_code,
           COALESCE(split_part(category_code, '.', 1), 'sin_clasificar') AS nivel_1,
           nullif(split_part(category_code, '.', 2), '')                AS nivel_2,
           nullif(split_part(category_code, '.', 3), '')                AS nivel_3
    FROM nuevos
), up AS (
    INSERT INTO silver.categorias AS c (category_id, category_code, nivel_1, nivel_2, nivel_3,
                                        version_id, actualizado_en)
    SELECT category_id, category_code, nivel_1, nivel_2, nivel_3,
           nextval('silver.cambios_seq'), now()
    FROM prep
    ORDER BY category_id
    ON CONFLICT (category_id) DO UPDATE
       SET category_code  = EXCLUDED.category_code,
           nivel_1        = EXCLUDED.nivel_1,
           nivel_2        = EXCLUDED.nivel_2,
           nivel_3        = EXCLUDED.nivel_3,
           version_id     = EXCLUDED.version_id,
           actualizado_en = now()
     WHERE EXCLUDED.category_code IS NOT NULL
       AND c.category_code IS DISTINCT FROM EXCLUDED.category_code
    RETURNING 1
)
SELECT (SELECT count(*) FROM silver.eventos
        WHERE silver_id > %(desde)s AND silver_id <= %(hasta)s) AS leidas,
       (SELECT count(*) FROM up)                              AS escritas,
       0::bigint                                              AS rechazadas;
