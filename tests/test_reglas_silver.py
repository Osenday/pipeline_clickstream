"""Reglas de rechazo de silver (función silver.f_bronze_validado) contra Postgres real.

Cada prueba inserta filas sintéticas en bronze DENTRO de una transacción y la revierte al
final: no deja rastro en la base. Si Postgres no está disponible, las pruebas se omiten.
"""

import pytest

from pipeline_clickstream.db import raw_connection

BUENA = {
    "row_idx": -9001,
    "event_time": "2019-11-01 10:00:00 UTC",
    "event_type": "view",
    "product_id": "1004767",
    "category_id": "2053013555631882655",
    "category_code": "electronics.smartphone",
    "brand": "samsung",
    "price": "254.82",
    "user_id": "512416379",
    "user_session": "8e8a2a5c-0c2a-4d0b-8a0f-2c8a5e8b5f11",
}


@pytest.fixture
def cur():
    try:
        conn = raw_connection()
    except Exception as exc:  # pragma: no cover - depende del entorno
        pytest.skip(f"Postgres no disponible: {exc}")
    try:
        with conn.cursor() as c:
            c.execute("SELECT to_regprocedure('silver.f_bronze_validado(bigint,bigint)')")
            if c.fetchone()[0] is None:
                pytest.skip("DDL no aplicado: corre `pipeline-clickstream init`")
            yield c
    finally:
        conn.rollback()
        conn.close()


def _motivo(cur, payload_invalido=False, **cambios):
    fila = {**BUENA, **cambios}
    cols = list(fila)
    cur.execute(
        f"INSERT INTO bronze.eventos_raw (fuente, archivo_origen, payload_invalido, {', '.join(cols)}) "
        f"VALUES ('prueba', 'pytest', %s, {', '.join(['%s'] * len(cols))}) RETURNING bronze_id",
        [payload_invalido, *fila.values()],
    )
    bronze_id = cur.fetchone()[0]
    cur.execute("SELECT motivo FROM silver.f_bronze_validado(%s, %s)", [bronze_id - 1, bronze_id])
    return cur.fetchone()[0]


def test_fila_valida_no_se_rechaza(cur):
    assert _motivo(cur) is None


def test_payload_invalido(cur):
    assert _motivo(cur, payload_invalido=True) == "payload_invalido"


@pytest.mark.parametrize("campo", ["event_time", "product_id", "category_id", "user_id", "user_session", "price"])
def test_campo_nulo(cur, campo):
    assert _motivo(cur, **{campo: None}) == "campo_nulo"
    assert _motivo(cur, **{campo: "   "}) == "campo_nulo"


def test_tipo_evento_invalido(cur):
    assert _motivo(cur, event_type="remove_from_cart") == "tipo_evento_invalido"


def test_tipo_evento_tolera_mayusculas_y_espacios(cur):
    assert _motivo(cur, event_type="  PURCHASE ") is None


@pytest.mark.parametrize(
    "cambio",
    [{"product_id": "abc"}, {"user_session": "no-es-uuid"}, {"event_time": "ayer"}, {"user_id": "-5"}],
)
def test_formato_invalido(cur, cambio):
    assert _motivo(cur, **cambio) == "formato_invalido"


@pytest.mark.parametrize("precio", ["0", "0.00", "-3.5", "100000.01", "12,50", "NaN"])
def test_precio_invalido(cur, precio):
    assert _motivo(cur, price=precio) == "precio_invalido"


@pytest.mark.parametrize("fecha", ["2019-09-30 23:59:59 UTC", "2019-12-01 00:00:00 UTC", "2026-01-01 00:00:00 UTC"])
def test_fecha_fuera_de_rango(cur, fecha):
    assert _motivo(cur, event_time=fecha) == "fecha_fuera_de_rango"


def test_marca_y_categoria_opcionales(cur):
    assert _motivo(cur, brand=None, category_code="") is None


def test_primera_regla_gana(cur):
    # Nulo y precio inválido a la vez: se reporta el primero del orden (campo_nulo).
    assert _motivo(cur, user_id=None, price="-1") == "campo_nulo"
