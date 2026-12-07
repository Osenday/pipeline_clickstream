-- severidad: bloqueante
-- descripcion: Doble clic en silver: más de una fila con la misma sesión, producto, acción y milisegundo
SELECT user_session, product_id, event_type, event_time, count(*) AS repeticiones,
       array_agg(row_idx ORDER BY row_idx) AS row_idx
FROM silver.eventos
GROUP BY user_session, product_id, event_type, event_time
HAVING count(*) > 1
