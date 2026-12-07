-- Bronze: una fila por línea de landing, sin transformar. Las columnas de la fuente se
-- guardan como texto tal como llegaron; el tipado ocurre en silver.
CREATE TABLE IF NOT EXISTS bronze.eventos_raw (
    bronze_id        bigserial PRIMARY KEY,
    row_idx          bigint,                 -- posición global de la fila en el dataset (llave natural)
    fuente           text        NOT NULL,   -- hf_parquet | hf_rows | inyectado
    archivo_origen   text        NOT NULL,   -- ruta relativa del archivo de landing
    kafka_particion  integer,
    kafka_offset     bigint,
    extraido_en      text,                   -- cuándo el producer leyó la fila de la API
    event_time       text,
    event_type       text,
    product_id       text,
    category_id      text,
    category_code    text,
    brand            text,
    price            text,
    user_id          text,
    user_session     text,
    payload_invalido boolean     NOT NULL DEFAULT false,
    payload_texto    text,                   -- línea original cuando no era JSON válido
    run_id           uuid,
    ingestado_en     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_bronze_eventos_row_idx ON bronze.eventos_raw (row_idx);
