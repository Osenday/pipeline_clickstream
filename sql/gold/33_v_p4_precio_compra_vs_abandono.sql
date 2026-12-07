-- table: gold.v_p4_precio_compra_vs_abandono
-- depends_on: gold.fact_eventos
-- checkpoint: gold.fact_eventos.row_idx
--
-- P4. Precio promedio y mediana de lo comprado frente a lo visto y abandonado.
-- Unidad: par (sesión, producto). Comprado = tiene al menos un purchase. Visto y
-- abandonado = tiene view y ningún purchase. Solo sesiones cerradas: sin eventos en los
-- 30 min anteriores al último evento cargado (los datos son históricos, no se usa now()).
--
-- Vista MATERIALIZADA: necesita agrupar todas las sesiones (~3.7 M hechos, 6–9 s), así que
-- se calcula aquí una vez por corrida y solo si llegaron hechos nuevos (checkpoint); el
-- tablero la lee al instante. REFRESH ... CONCURRENTLY no bloquea a Metabase mientras se
-- recalcula (requiere el índice único sobre grupo).
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
               WHERE n.nspname = 'gold' AND c.relname = 'v_p4_precio_compra_vs_abandono' AND c.relkind = 'v') THEN
        DROP VIEW gold.v_p4_precio_compra_vs_abandono;
    END IF;
END $$;

CREATE MATERIALIZED VIEW IF NOT EXISTS gold.v_p4_precio_compra_vs_abandono AS
WITH corte AS (
    SELECT max(ts_evento) - interval '30 minutes' AS ts FROM gold.fact_eventos
), sesiones_cerradas AS (
    SELECT sesion_id
    FROM gold.fact_eventos
    GROUP BY sesion_id
    HAVING max(ts_evento) < (SELECT ts FROM corte)
), pares AS (
    SELECT f.sesion_id, f.producto_key,
           MAX(f.es_vista)  AS vio,
           MAX(f.es_compra) AS compro,
           AVG(f.precio)    AS precio
    FROM gold.fact_eventos f
    JOIN sesiones_cerradas s USING (sesion_id)
    GROUP BY f.sesion_id, f.producto_key
)
SELECT CASE WHEN compro = 1 THEN 'comprado' ELSE 'visto y abandonado' END AS grupo,
       COUNT(*)                                               AS pares_sesion_producto,
       ROUND(AVG(precio), 2)                                  AS precio_promedio,
       ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY precio)::numeric, 2) AS precio_mediana
FROM pares
WHERE vio = 1 OR compro = 1
GROUP BY 1
ORDER BY 1;

CREATE UNIQUE INDEX IF NOT EXISTS ux_gold_v_p4_grupo ON gold.v_p4_precio_compra_vs_abandono (grupo);
GRANT SELECT ON gold.v_p4_precio_compra_vs_abandono TO metabase_ro;

REFRESH MATERIALIZED VIEW CONCURRENTLY gold.v_p4_precio_compra_vs_abandono;

SELECT (SELECT count(*) FROM gold.fact_eventos
        WHERE row_idx > %(desde)s AND row_idx <= %(hasta)s) AS leidas,
       (SELECT count(*) FROM gold.v_p4_precio_compra_vs_abandono) AS escritas,
       0::bigint AS rechazadas;
