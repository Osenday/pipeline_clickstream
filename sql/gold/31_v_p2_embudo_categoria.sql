-- table: gold.v_p2_embudo_categoria
-- depends_on: gold.fact_eventos, gold.dim_producto, gold.dim_categoria
--
-- P2. Categorías con muchas vistas y baja tasa de carrito o compra.
-- Alerta: vistas por encima del promedio Y tasa de compra por debajo del promedio.
-- 'sin_clasificar' se muestra pero no entra en los promedios ni en la alerta.
CREATE OR REPLACE VIEW gold.v_p2_embudo_categoria AS
WITH c AS (
    SELECT cat.nivel_1      AS categoria,
           SUM(f.es_vista)   AS vistas,
           SUM(f.es_carrito) AS carritos,
           SUM(f.es_compra)  AS compras
    FROM gold.fact_eventos f
    JOIN gold.dim_producto  p   ON p.producto_key    = f.producto_key
    JOIN gold.dim_categoria cat ON cat.categoria_key = p.categoria_key
    GROUP BY cat.nivel_1
), r AS (
    SELECT *,
           carritos::numeric / NULLIF(vistas, 0) AS tasa_carrito,
           compras::numeric  / NULLIF(vistas, 0) AS tasa_compra
    FROM c
), prom AS (
    SELECT AVG(vistas) AS vistas_prom, AVG(tasa_compra) AS tasa_compra_prom
    FROM r
    WHERE categoria <> 'sin_clasificar'
)
SELECT r.categoria,
       r.vistas,
       r.carritos,
       r.compras,
       ROUND(r.tasa_carrito, 4) AS tasa_carrito,
       ROUND(r.tasa_compra, 4)  AS tasa_compra,
       COALESCE(r.categoria <> 'sin_clasificar'
                AND r.vistas > prom.vistas_prom
                AND r.tasa_compra < prom.tasa_compra_prom, false) AS alerta_abandono
FROM r CROSS JOIN prom
ORDER BY r.vistas DESC;

SELECT 0::bigint AS leidas, 0::bigint AS escritas, 0::bigint AS rechazadas;
