-- table: silver.usuarios
-- depends_on: silver.eventos
-- checkpoint: silver.eventos.silver_id
--
-- Primer y último evento visto por usuario. primer_evento solo puede bajar y
-- ultimo_evento solo subir, así que reprocesar el mismo lote no cambia nada.
WITH lote AS (
    SELECT user_id, min(event_time) AS primero, max(event_time) AS ultimo
    FROM silver.eventos
    WHERE silver_id > %(desde)s AND silver_id <= %(hasta)s
    GROUP BY user_id
), up AS (
    INSERT INTO silver.usuarios AS u (user_id, primer_evento, ultimo_evento, version_id,
                                      actualizado_en)
    SELECT user_id, primero, ultimo, nextval('silver.cambios_seq'), now()
    FROM lote
    ORDER BY user_id
    ON CONFLICT (user_id) DO UPDATE
       SET primer_evento  = LEAST(u.primer_evento, EXCLUDED.primer_evento),
           ultimo_evento  = GREATEST(u.ultimo_evento, EXCLUDED.ultimo_evento),
           version_id     = EXCLUDED.version_id,
           actualizado_en = now()
     WHERE EXCLUDED.primer_evento < u.primer_evento
        OR EXCLUDED.ultimo_evento > u.ultimo_evento
    RETURNING 1
)
SELECT (SELECT count(*) FROM silver.eventos
        WHERE silver_id > %(desde)s AND silver_id <= %(hasta)s) AS leidas,
       (SELECT count(*) FROM up)                              AS escritas,
       0::bigint                                              AS rechazadas;
