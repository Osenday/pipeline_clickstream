-- table: gold.v_salud_pipeline
-- depends_on: gold.fact_eventos
--
-- Salud del pipeline para el tablero: última corrida, su estado y filas, frescura y
-- pruebas con filas malas. Frescura = minutos desde la última fila del flujo continuo
-- cargada en gold (umbral de alerta: 6 min, igual que la prueba t11).
CREATE OR REPLACE VIEW gold.v_salud_pipeline AS
WITH ultima AS (
    SELECT * FROM meta.run_log
    WHERE paso = 'RESUMEN'
    ORDER BY inicio DESC
    LIMIT 1
), hechos AS (
    SELECT count(*)         AS hechos_totales,
           max(ts_evento)   AS ultimo_evento_fuente,
           max(extraido_en) AS ultima_extraccion_cargada
    FROM gold.fact_eventos
)
SELECT u.run_id,
       u.inicio,
       u.fin,
       u.estado,
       u.filas_leidas,
       u.filas_escritas,
       u.filas_rechazadas,
       h.hechos_totales,
       h.ultimo_evento_fuente,
       h.ultima_extraccion_cargada,
       ROUND(EXTRACT(epoch FROM now() - h.ultima_extraccion_cargada)::numeric / 60, 1)
           AS frescura_min,
       (SELECT count(*) FROM meta.test_results t
         WHERE t.run_id = u.run_id AND t.resultado <> 'OK') AS pruebas_no_ok
FROM ultima u CROSS JOIN hechos h;

SELECT 0::bigint AS leidas, 0::bigint AS escritas, 0::bigint AS rechazadas;
