-- severidad: bloqueante
-- descripcion: row_idx repetido en gold.fact_eventos (un evento cargado dos veces)
SELECT row_idx, count(*) AS repeticiones
FROM gold.fact_eventos
GROUP BY row_idx
HAVING count(*) > 1
