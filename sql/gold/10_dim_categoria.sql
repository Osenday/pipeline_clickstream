-- table: gold.dim_categoria
-- depends_on: silver.categorias
-- checkpoint: silver.categorias.version_id
--
-- SCD tipo 1: si cambia el código de la categoría se sobrescribe. hash_atributos evita
-- actualizaciones vacías, así actualizado_en marca un cambio real.
WITH src AS (
    SELECT category_id, category_code, nivel_1, nivel_2, nivel_3,
           md5(concat_ws('|', category_code, nivel_1, nivel_2, nivel_3)) AS hash_atributos
    FROM silver.categorias
    WHERE version_id > %(desde)s AND version_id <= %(hasta)s
), up AS (
    INSERT INTO gold.dim_categoria AS d (category_id, category_code, nivel_1, nivel_2, nivel_3,
                                         hash_atributos, actualizado_en)
    SELECT category_id, category_code, nivel_1, nivel_2, nivel_3, hash_atributos, now()
    FROM src
    ORDER BY category_id
    ON CONFLICT (category_id) DO UPDATE
       SET category_code  = EXCLUDED.category_code,
           nivel_1        = EXCLUDED.nivel_1,
           nivel_2        = EXCLUDED.nivel_2,
           nivel_3        = EXCLUDED.nivel_3,
           hash_atributos = EXCLUDED.hash_atributos,
           actualizado_en = now()
     WHERE d.hash_atributos IS DISTINCT FROM EXCLUDED.hash_atributos
    RETURNING 1
)
SELECT (SELECT count(*) FROM src) AS leidas,
       (SELECT count(*) FROM up)  AS escritas,
       0::bigint                  AS rechazadas;
