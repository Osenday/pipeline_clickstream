-- severidad: bloqueante
-- descripcion: Hechos con banderas inconsistentes (no suman 1, no coinciden con tipo_evento) o monto en un evento que no es compra
SELECT row_idx, tipo_evento, es_vista, es_carrito, es_compra, monto_compra
FROM gold.fact_eventos
WHERE es_vista + es_carrito + es_compra <> 1
   OR (tipo_evento = 'view'     AND es_vista   <> 1)
   OR (tipo_evento = 'cart'     AND es_carrito <> 1)
   OR (tipo_evento = 'purchase' AND es_compra  <> 1)
   OR (es_compra = 0 AND monto_compra <> 0)
   OR (es_compra = 1 AND monto_compra <> precio)
