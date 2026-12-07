-- table: gold.dim_usuario
-- depends_on: silver.usuarios
-- checkpoint: silver.usuarios.version_id
--
-- SCD tipo 1: primer_evento solo baja y ultimo_evento solo sube.
WITH src AS (
    SELECT user_id, primer_evento, ultimo_evento
    FROM silver.usuarios
    WHERE version_id > %(desde)s AND version_id <= %(hasta)s
), up AS (
    INSERT INTO gold.dim_usuario AS d (user_id, primer_evento, ultimo_evento, actualizado_en)
    SELECT user_id, primer_evento, ultimo_evento, now()
    FROM src
    ORDER BY user_id
    ON CONFLICT (user_id) DO UPDATE
       SET primer_evento  = LEAST(d.primer_evento, EXCLUDED.primer_evento),
           ultimo_evento  = GREATEST(d.ultimo_evento, EXCLUDED.ultimo_evento),
           actualizado_en = now()
     WHERE EXCLUDED.primer_evento < d.primer_evento
        OR EXCLUDED.ultimo_evento > d.ultimo_evento
    RETURNING 1
)
SELECT (SELECT count(*) FROM src) AS leidas,
       (SELECT count(*) FROM up)  AS escritas,
       0::bigint                  AS rechazadas;
