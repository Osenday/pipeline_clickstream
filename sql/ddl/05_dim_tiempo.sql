-- dim_tiempo: una fila por hora UTC, del 2019-10-01 al 2019-12-31. Estática (SCD tipo 0).
INSERT INTO gold.dim_tiempo (tiempo_key, ts_hora, fecha, anio, mes, dia, hora, dia_semana,
                             nombre_dia, es_fin_semana)
SELECT to_char(ts AT TIME ZONE 'UTC', 'YYYYMMDDHH24')::int,
       ts,
       (ts AT TIME ZONE 'UTC')::date,
       extract(year  FROM ts AT TIME ZONE 'UTC')::smallint,
       extract(month FROM ts AT TIME ZONE 'UTC')::smallint,
       extract(day   FROM ts AT TIME ZONE 'UTC')::smallint,
       extract(hour  FROM ts AT TIME ZONE 'UTC')::smallint,
       extract(dow   FROM ts AT TIME ZONE 'UTC')::smallint,
       (ARRAY['domingo','lunes','martes','miércoles','jueves','viernes','sábado'])
           [extract(dow FROM ts AT TIME ZONE 'UTC')::int + 1],
       extract(dow FROM ts AT TIME ZONE 'UTC') IN (0, 6)
FROM generate_series(timestamptz '2019-10-01 00:00:00+00',
                     timestamptz '2019-12-31 23:00:00+00',
                     interval '1 hour') AS ts
ON CONFLICT (tiempo_key) DO NOTHING;
