-- table: gold.v_p3_horas_pico
-- depends_on: gold.fact_eventos, gold.dim_tiempo
--
-- P3. Horas pico: interacciones promedio por día en cada hora (UTC, como la fuente).
-- Se promedia por día para que una hora no pese más solo porque hubo más días con datos.
CREATE OR REPLACE VIEW gold.v_p3_horas_pico AS
SELECT t.hora                  AS hora_utc,
       COUNT(*)                AS interacciones,
       COUNT(DISTINCT t.fecha) AS dias,
       ROUND(COUNT(*)::numeric / COUNT(DISTINCT t.fecha), 1) AS promedio_por_dia
FROM gold.fact_eventos f
JOIN gold.dim_tiempo t ON t.tiempo_key = f.tiempo_key
GROUP BY t.hora
ORDER BY t.hora;

SELECT 0::bigint AS leidas, 0::bigint AS escritas, 0::bigint AS rechazadas;
