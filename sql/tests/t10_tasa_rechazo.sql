-- severidad: advertencia
-- descripcion: La última carga a silver.eventos rechazó más del 5 por ciento de las filas leídas
SELECT run_id, inicio, filas_leidas, filas_rechazadas,
       ROUND(filas_rechazadas::numeric / filas_leidas, 4) AS tasa_rechazo,
       detalle -> 'rechazos_por_motivo' AS rechazos_por_motivo
FROM (
    SELECT * FROM meta.run_log
    WHERE paso = 'silver.eventos' AND estado <> 'EN_CURSO'
    ORDER BY inicio DESC
    LIMIT 1
) ultima
WHERE filas_leidas > 0
  AND filas_rechazadas::numeric / filas_leidas > 0.05
