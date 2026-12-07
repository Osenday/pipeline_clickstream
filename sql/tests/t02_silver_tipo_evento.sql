-- severidad: bloqueante
-- descripcion: Eventos en silver con event_type fuera de view, cart o purchase
SELECT row_idx, bronze_id, event_type
FROM silver.eventos
WHERE event_type NOT IN ('view', 'cart', 'purchase')
