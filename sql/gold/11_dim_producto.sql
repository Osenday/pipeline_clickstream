-- table: gold.dim_producto
-- depends_on: silver.productos, gold.dim_categoria
-- checkpoint: silver.productos.version_id
--
-- SCD tipo 1 sobre (categoría, marca). El precio NO vive aquí: cambia con frecuencia y se
-- guarda en el hecho, al momento del evento. Si silver solo cambió el último precio o la
-- fecha de última vista, el hash no cambia y la fila de gold queda intacta.
WITH src AS (
    SELECT p.product_id, c.categoria_key, COALESCE(p.brand, 'sin_marca') AS marca
    FROM silver.productos p
    JOIN gold.dim_categoria c ON c.category_id = p.category_id
    WHERE p.version_id > %(desde)s AND p.version_id <= %(hasta)s
), leidas AS (
    SELECT count(*) AS n FROM silver.productos
    WHERE version_id > %(desde)s AND version_id <= %(hasta)s
), up AS (
    INSERT INTO gold.dim_producto AS d (product_id, categoria_key, marca, hash_atributos)
    SELECT product_id, categoria_key, marca, md5(concat_ws('|', categoria_key, marca))
    FROM src
    ORDER BY product_id
    ON CONFLICT (product_id) DO UPDATE
       SET categoria_key  = EXCLUDED.categoria_key,
           marca          = EXCLUDED.marca,
           hash_atributos = EXCLUDED.hash_atributos,
           actualizado_en = now()
     WHERE d.hash_atributos IS DISTINCT FROM EXCLUDED.hash_atributos
    RETURNING 1
)
SELECT leidas.n                            AS leidas,
       (SELECT count(*) FROM up)           AS escritas,
       leidas.n - (SELECT count(*) FROM src) AS rechazadas   -- productos sin categoría en gold
FROM leidas;
