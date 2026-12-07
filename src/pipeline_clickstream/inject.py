"""Inyecta en landing un archivo con filas malas conocidas, para demostrar que el flujo las
rechaza con el motivo correcto y que gold no cambia. No toca silver ni gold directamente.

Cada fila apunta a un motivo de rechazo distinto. Las dos últimas copian un evento real ya
cargado: una con otro row_idx (doble clic) y otra con el mismo row_idx (duplicado).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

from .config import settings
from .db import transaction
from .io_utils import write_atomic


def _evento_real() -> dict:
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT row_idx, to_char(event_time AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
                      event_type, product_id, category_id, category_code, brand, price::float,
                      user_id, user_session::text
               FROM silver.eventos ORDER BY silver_id LIMIT 1"""
        )
        r = cur.fetchone()
    if r is None:
        raise RuntimeError("silver.eventos está vacío: corre el pipeline antes de inyectar")
    keys = ["row_idx", "event_time", "event_type", "product_id", "category_id", "category_code",
            "brand", "price", "user_id", "user_session"]
    return dict(zip(keys, r))


def run() -> tuple[Path, list[str]]:
    real = _evento_real()
    row_real = {k: v for k, v in real.items() if k != "row_idx"}
    ahora = datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")

    def sobre(row_idx, row):
        return json.dumps({"schema_version": 1, "fuente": "inyectado", "row_idx": row_idx,
                           "extraido_en": ahora, "row": row})

    casos = [
        ("payload_invalido", "{esto no es json"),
        ("campo_nulo", sobre(-101, {**row_real, "user_session": None})),
        ("precio_invalido", sobre(-102, {**row_real, "price": 0.0})),
        ("tipo_evento_invalido", sobre(-103, {**row_real, "event_type": "click"})),
        ("fecha_fuera_de_rango", sobre(-104, {**row_real, "event_time": "2018-01-01T00:00:00.000Z"})),
        ("formato_invalido", sobre(-105, {**row_real, "product_id": "abc"})),
        ("doble_clic", sobre(-106, row_real)),
        ("duplicado_row_idx", sobre(real["row_idx"], row_real)),
    ]
    fecha = datetime.now(UTC).strftime("%Y-%m-%d")
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S")
    path = settings.landing_stream / f"fecha={fecha}" / f"inyectado_{stamp}.jsonl"
    write_atomic(path, [(linea + "\n").encode() for _, linea in casos])
    return path, [m for m, _ in casos]
