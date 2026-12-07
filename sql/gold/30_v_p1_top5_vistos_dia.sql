-- table: gold.v_p1_top5_vistos_dia
-- depends_on: gold.fact_eventos, gold.dim_producto, gold.dim_categoria, gold.dim_tiempo
--
-- P1. Top 5 de productos más vistos del día y su categoría.
-- "Del día" = último día con datos cargados (los eventos son de nov. 2019).
CREATE OR REPLACE VIEW gold.v_p1_top5_vistos_dia AS
WITH dia AS (
    SELECT (max(ts_evento) AT TIME ZONE 'UTC')::date AS fecha FROM gold.fact_eventos
)
SELECT d.fecha,
       p.product_id,
       p.marca,
       c.nivel_1                          AS categoria,
       COALESCE(c.category_code, 'sin_clasificar') AS category_code,
       SUM(f.es_vista)                    AS vistas
FROM gold.fact_eventos f
JOIN gold.dim_tiempo    t ON t.tiempo_key    = f.tiempo_key
JOIN dia                d ON d.fecha         = t.fecha
JOIN gold.dim_producto  p ON p.producto_key  = f.producto_key
JOIN gold.dim_categoria c ON c.categoria_key = p.categoria_key
GROUP BY d.fecha, p.product_id, p.marca, c.nivel_1, c.category_code
ORDER BY vistas DESC, p.product_id
LIMIT 5;

SELECT 0::bigint AS leidas, 0::bigint AS escritas, 0::bigint AS rechazadas;
