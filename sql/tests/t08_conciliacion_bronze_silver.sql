-- severidad: bloqueante
-- descripcion: Conciliación: cada fila de bronze ya procesada está exactamente una vez en silver.eventos o en silver.eventos_rechazados
WITH cp AS (
    SELECT COALESCE((SELECT valor FROM meta.checkpoints
                     WHERE nombre = 'silver.eventos_rechazados'), 0) AS hasta
)
SELECT b.bronze_id, b.row_idx,
       (s.bronze_id IS NOT NULL) AS en_silver,
       (r.bronze_id IS NOT NULL) AS en_rechazados
FROM bronze.eventos_raw b
CROSS JOIN cp
LEFT JOIN silver.eventos s            ON s.bronze_id = b.bronze_id
LEFT JOIN silver.eventos_rechazados r ON r.bronze_id = b.bronze_id
WHERE b.bronze_id <= cp.hasta
  AND (s.bronze_id IS NULL) = (r.bronze_id IS NULL)
