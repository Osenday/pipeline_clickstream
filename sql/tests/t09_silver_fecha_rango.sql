-- severidad: bloqueante
-- descripcion: Eventos en silver con fecha fuera del rango de la fuente [2019-10-01, 2019-12-01)
SELECT row_idx, bronze_id, event_time
FROM silver.eventos
WHERE event_time <  timestamptz '2019-10-01 00:00:00+00'
   OR event_time >= timestamptz '2019-12-01 00:00:00+00'
