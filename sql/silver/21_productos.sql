-- table: silver.productos
-- depends_on: silver.eventos
-- checkpoint: silver.eventos.silver_id
--
-- Último estado conocido por product_id: categoría, marca, último precio y cuándo se vio.
-- Solo se actualiza si el evento nuevo es más reciente que lo guardado; una marca nula no
-- borra una ya conocida. Cambios reales toman un version_id nuevo (gold lee por él).
WITH lote AS (
    SELECT product_id, category_id, brand, price, event_time, silver_id
    FROM silver.eventos
    WHERE silver_id > %(desde)s AND silver_id <= %(hasta)s
), ult AS (
    SELECT DISTINCT ON (product_id) product_id, category_id, price AS ultimo_precio,
           event_time AS visto
    FROM lote
    ORDER BY product_id, event_time DESC, silver_id DESC
), marca AS (
    SELECT DISTINCT ON (product_id) product_id, brand
    FROM lote
    WHERE brand IS NOT NULL
    ORDER BY product_id, event_time DESC, silver_id DESC
), nuevos AS (
    SELECT u.product_id, u.category_id, m.brand, u.ultimo_precio, u.visto
    FROM ult u LEFT JOIN marca m USING (product_id)
), up AS (
    INSERT INTO silver.productos AS p (product_id, category_id, brand, ultimo_precio,
                                       visto_ultima_vez, version_id, actualizado_en)
    SELECT product_id, category_id, brand, ultimo_precio, visto,
           nextval('silver.cambios_seq'), now()
    FROM nuevos
    ORDER BY product_id
    ON CONFLICT (product_id) DO UPDATE
       SET category_id      = EXCLUDED.category_id,
           brand            = COALESCE(EXCLUDED.brand, p.brand),
           ultimo_precio    = EXCLUDED.ultimo_precio,
           visto_ultima_vez = EXCLUDED.visto_ultima_vez,
           version_id       = EXCLUDED.version_id,
           actualizado_en   = now()
     WHERE EXCLUDED.visto_ultima_vez > p.visto_ultima_vez
       AND (p.category_id, p.brand, p.ultimo_precio)
           IS DISTINCT FROM (EXCLUDED.category_id, COALESCE(EXCLUDED.brand, p.brand),
                             EXCLUDED.ultimo_precio)
    RETURNING 1
)
SELECT (SELECT count(*) FROM lote) AS leidas,
       (SELECT count(*) FROM up)   AS escritas,
       0::bigint                   AS rechazadas;
