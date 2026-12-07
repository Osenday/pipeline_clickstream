-- severidad: bloqueante
-- descripcion: Eventos en silver con algún campo obligatorio nulo
SELECT row_idx, bronze_id, event_time, event_type, product_id, category_id, price, user_id, user_session
FROM silver.eventos
WHERE event_time IS NULL OR event_type IS NULL OR product_id IS NULL OR category_id IS NULL
   OR price IS NULL OR user_id IS NULL OR user_session IS NULL
