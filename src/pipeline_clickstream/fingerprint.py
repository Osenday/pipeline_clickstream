"""Huella de gold: demuestra que correr la carga dos veces deja gold igual.

Por tabla: número de filas + suma de un hash de 60 bits por fila (independiente del orden).
Se calcula sobre las columnas de NEGOCIO con llaves naturales (no sustitutas ni columnas de
linaje como run_id o cargado_en), para que también sirva al reconstruir desde landing.
"""

from __future__ import annotations

import hashlib

from .db import transaction

CONSULTAS = {
    "gold.dim_tiempo": "SELECT tiempo_key, fecha, hora FROM gold.dim_tiempo",
    "gold.dim_categoria": "SELECT category_id, category_code, nivel_1, nivel_2, nivel_3 FROM gold.dim_categoria",
    "gold.dim_producto": (
        "SELECT p.product_id, c.category_id, p.marca FROM gold.dim_producto p "
        "JOIN gold.dim_categoria c USING (categoria_key)"
    ),
    "gold.dim_usuario": "SELECT user_id, primer_evento, ultimo_evento FROM gold.dim_usuario",
    "gold.fact_eventos": (
        "SELECT f.row_idx, f.tiempo_key, p.product_id, u.user_id, f.sesion_id, f.ts_evento, "
        "f.tipo_evento, f.precio, f.monto_compra FROM gold.fact_eventos f "
        "JOIN gold.dim_producto p USING (producto_key) JOIN gold.dim_usuario u USING (usuario_key)"
    ),
}


def calcular() -> dict:
    tablas: dict[str, dict] = {}
    with transaction() as conn, conn.cursor() as cur:
        for tabla, sql in CONSULTAS.items():
            cur.execute(
                "SELECT count(*), COALESCE(sum(('x' || substr(md5(q::text), 1, 15))::bit(60)::bigint::numeric), 0) "
                f"FROM ({sql}) q"
            )
            filas, suma = cur.fetchone()
            tablas[tabla] = {"filas": int(filas), "hash": hashlib.md5(str(suma).encode()).hexdigest()[:16]}
    global_hash = hashlib.md5(
        "|".join(f"{t}:{v['filas']}:{v['hash']}" for t, v in sorted(tablas.items())).encode()
    ).hexdigest()[:16]
    return {"global": global_hash, "tablas": tablas}
