-- severidad: bloqueante
-- descripcion: Hechos sin su dimensión de producto, usuario o tiempo, o productos sin categoría
SELECT 'fact->dim_producto' AS relacion, f.row_idx::text AS llave
FROM gold.fact_eventos f LEFT JOIN gold.dim_producto p ON p.producto_key = f.producto_key
WHERE p.producto_key IS NULL
UNION ALL
SELECT 'fact->dim_usuario', f.row_idx::text
FROM gold.fact_eventos f LEFT JOIN gold.dim_usuario u ON u.usuario_key = f.usuario_key
WHERE u.usuario_key IS NULL
UNION ALL
SELECT 'fact->dim_tiempo', f.row_idx::text
FROM gold.fact_eventos f LEFT JOIN gold.dim_tiempo t ON t.tiempo_key = f.tiempo_key
WHERE t.tiempo_key IS NULL
UNION ALL
SELECT 'dim_producto->dim_categoria', p.product_id::text
FROM gold.dim_producto p LEFT JOIN gold.dim_categoria c ON c.categoria_key = p.categoria_key
WHERE c.categoria_key IS NULL
