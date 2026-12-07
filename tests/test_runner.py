"""Pruebas unitarias del runner de SQL (no requieren base de datos)."""

from pathlib import Path

import pytest

from pipeline_clickstream.runner import (
    SqlModel,
    load_layer,
    parse_model,
    topological_order,
)


def _m(name: str, table: str, deps: list[str] | None = None) -> SqlModel:
    return SqlModel(path=Path(name), table=table, depends_on=deps or [])


def test_parse_model_lee_cabeceras(tmp_path):
    f = tmp_path / "10_x.sql"
    f.write_text(
        "-- table: silver.x\n-- depends_on: bronze.a, silver.y\n-- checkpoint: bronze.a.bronze_id\nSELECT 1;\n",
        encoding="utf-8",
    )
    m = parse_model(f)
    assert m.table == "silver.x"
    assert m.depends_on == ["bronze.a", "silver.y"]
    assert m.checkpoint == ("bronze.a", "bronze_id")


def test_parse_model_sin_table_falla(tmp_path):
    f = tmp_path / "bad.sql"
    f.write_text("SELECT 1;\n", encoding="utf-8")
    with pytest.raises(ValueError, match="table"):
        parse_model(f)


def test_orden_respeta_dependencias_y_no_el_nombre():
    # El archivo "00" depende del "99": debe ir después aunque su nombre ordene antes.
    models = [_m("00_hijo.sql", "g.hijo", ["g.padre"]), _m("99_padre.sql", "g.padre", ["bronze.x"])]
    assert [m.table for m in topological_order(models)] == ["g.padre", "g.hijo"]


def test_orden_desempata_por_nombre():
    models = [_m("20_b.sql", "g.b"), _m("10_a.sql", "g.a"), _m("30_c.sql", "g.c", ["g.a", "g.b"])]
    assert [m.table for m in topological_order(models)] == ["g.a", "g.b", "g.c"]


def test_ciclo_es_detectado():
    models = [_m("a.sql", "g.a", ["g.b"]), _m("b.sql", "g.b", ["g.a"])]
    with pytest.raises(ValueError, match="Ciclo"):
        topological_order(models)


def test_tabla_duplicada_es_detectada():
    with pytest.raises(ValueError, match="misma tabla"):
        topological_order([_m("a.sql", "g.a"), _m("b.sql", "g.a")])


@pytest.mark.parametrize("layer", ["silver", "gold"])
def test_capas_reales_ordenan_sin_error(layer):
    ordered = load_layer(layer)
    pos = {m.table: i for i, m in enumerate(ordered)}
    for m in ordered:
        for d in m.depends_on:
            if d in pos:
                assert pos[d] < pos[m.table], f"{m.table} corre antes que su dependencia {d}"


def test_fact_corre_despues_de_todas_las_dimensiones():
    tablas = [m.table for m in load_layer("gold")]
    fact = tablas.index("gold.fact_eventos")
    for dim in ("gold.dim_categoria", "gold.dim_producto", "gold.dim_usuario"):
        assert tablas.index(dim) < fact
