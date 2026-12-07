-- severidad: bloqueante
-- descripcion: Eventos en silver con precio menor o igual a 0 o mayor a 100,000
SELECT row_idx, bronze_id, price
FROM silver.eventos
WHERE price <= 0 OR price > 100000
