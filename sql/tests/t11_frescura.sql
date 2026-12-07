-- severidad: advertencia
-- descripcion: Frescura: con el producer activo, lo último cargado en gold tiene más de 6 minutos (mismo umbral que el criterio de éxito 8)
SELECT max(f.extraido_en)          AS ultima_extraccion_cargada,
       now() - max(f.extraido_en)  AS retraso
FROM gold.fact_eventos f
HAVING max(f.extraido_en) IS NOT NULL
   AND now() - max(f.extraido_en) > interval '6 minutes'
   AND EXISTS (SELECT 1 FROM meta.checkpoints c
               WHERE c.nombre = 'producer_rows'
                 AND c.actualizado_en > now() - interval '6 minutes')
