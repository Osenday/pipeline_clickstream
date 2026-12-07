"""Runner de transformaciones: un archivo .sql por tabla, ejecutado en orden de dependencias.

Cada archivo declara en su cabecera:
    -- table: silver.eventos
    -- depends_on: bronze.eventos_raw, ...
    -- checkpoint: bronze.eventos_raw.bronze_id      (opcional: lectura incremental)

Para cada archivo, en UNA transacción:
    desde = meta.checkpoints[table] (0 si no existe)
    hasta = max(<columna del checkpoint>) en este momento
    si hasta <= desde -> nada nuevo, no se ejecuta (leídas = 0)
    ejecuta el SQL con %(desde)s, %(hasta)s, %(run_id)s; la última sentencia devuelve
    (leidas, escritas, rechazadas)
    meta.checkpoints[table] = hasta
Si un archivo falla se revierte solo él (y su checkpoint) y no se ejecuta nada que dependa
de él, directa o indirectamente.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from pathlib import Path

from .config import settings
from .db import get_checkpoint, set_checkpoint, transaction
from .logging_setup import kv
from .run_log import RunLog

_HEADER = re.compile(r"^--\s*(table|depends_on|checkpoint)\s*:\s*(.+?)\s*$", re.MULTILINE)


@dataclass
class SqlModel:
    path: Path
    table: str
    depends_on: list[str] = field(default_factory=list)
    checkpoint: tuple[str, str] | None = None  # (tabla_origen, columna)
    sql: str = ""


def parse_model(path: Path) -> SqlModel:
    text = path.read_text(encoding="utf-8")
    headers: dict[str, str] = {}
    for key, value in _HEADER.findall(text):
        headers.setdefault(key, value)
    if "table" not in headers:
        raise ValueError(f"{path.name}: falta la cabecera '-- table:'")
    deps = [d.strip() for d in headers.get("depends_on", "").split(",") if d.strip()]
    checkpoint = None
    if "checkpoint" in headers:
        parts = headers["checkpoint"].split()[0].rsplit(".", 1)
        if len(parts) != 2:
            raise ValueError(f"{path.name}: checkpoint debe ser esquema.tabla.columna")
        checkpoint = (parts[0], parts[1])
    return SqlModel(path=path, table=headers["table"], depends_on=deps, checkpoint=checkpoint, sql=text)


def topological_order(models: list[SqlModel]) -> list[SqlModel]:
    """Orden de Kahn. Las dependencias externas al conjunto (p. ej. bronze) se ignoran.
    Empates: por nombre de archivo, para que el orden sea determinista. Falla si hay ciclo."""
    by_table = {m.table: m for m in models}
    if len(by_table) != len(models):
        raise ValueError("Dos archivos declaran la misma tabla")
    pending = {m.table: {d for d in m.depends_on if d in by_table} for m in models}
    ordered: list[SqlModel] = []
    while pending:
        ready = sorted((t for t, deps in pending.items() if not deps), key=lambda t: by_table[t].path.name)
        if not ready:
            raise ValueError(f"Ciclo de dependencias entre: {sorted(pending)}")
        for table in ready:
            ordered.append(by_table[table])
            del pending[table]
            for deps in pending.values():
                deps.discard(table)
    return ordered


def load_layer(layer: str) -> list[SqlModel]:
    return topological_order([parse_model(p) for p in sorted((settings.sql_dir / layer).glob("*.sql"))])


def _ident(name: str) -> str:
    if not re.fullmatch(r"[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)?", name):
        raise ValueError(f"Identificador inválido: {name}")
    return name


def run_layer(layer: str, run_id: str, run_log: RunLog, log: logging.Logger) -> tuple[bool, dict]:
    """Ejecuta una capa completa. Devuelve (todo_ok, totales por tabla)."""
    models = load_layer(layer)
    log.info(f"run_id={run_id[:8]} | paso={layer} | orden | " + " -> ".join(m.table for m in models))
    fallidas: set[str] = set()
    totales: dict[str, dict] = {}
    for model in models:
        bloqueada = [d for d in model.depends_on if d in fallidas]
        if bloqueada:
            fallidas.add(model.table)
            with run_log.paso(model.table) as paso:
                paso.estado = "OMITIDO_DEPENDENCIA"
                paso.detalle["dependencia_fallida"] = ",".join(bloqueada)
            continue
        try:
            with run_log.paso(model.table) as paso:
                paso.detalle["archivo"] = f"sql/{layer}/{model.path.name}"
                with transaction() as conn, conn.cursor() as cur:
                    desde, hasta = 0, 0
                    if model.checkpoint:
                        src, col = model.checkpoint
                        desde = get_checkpoint(conn, model.table) or 0
                        cur.execute(f"SELECT COALESCE(max({_ident(col)}), 0) FROM {_ident(src)}")
                        hasta = int(cur.fetchone()[0])
                        paso.detalle["checkpoint"] = f"{desde}->{max(hasta, desde)}"
                        if hasta <= desde:
                            paso.detalle["nada_nuevo"] = True
                            totales[model.table] = {"leidas": 0, "escritas": 0, "rechazadas": 0}
                            continue
                    cur.execute(model.sql, {"desde": desde, "hasta": hasta, "run_id": run_id})
                    leidas, escritas, rechazadas = (int(x or 0) for x in cur.fetchone())
                    paso.leidas, paso.escritas, paso.rechazadas = leidas, escritas, rechazadas
                    if model.table == "silver.eventos_rechazados":
                        cur.execute(
                            "SELECT motivo, count(*) FROM silver.eventos_rechazados "
                            "WHERE run_id = %s GROUP BY motivo ORDER BY 2 DESC",
                            (run_id,),
                        )
                        paso.detalle["rechazos_por_motivo"] = {m: int(n) for m, n in cur.fetchall()}
                    if model.checkpoint:
                        set_checkpoint(conn, model.table, hasta)
                totales[model.table] = {"leidas": leidas, "escritas": escritas, "rechazadas": rechazadas}
        except Exception:
            fallidas.add(model.table)
    if fallidas:
        log.error(f"run_id={run_id[:8]} | paso={layer} | " + kv(fallidas=",".join(sorted(fallidas))))
    return not fallidas, totales


def reset_checkpoints(layers: tuple[str, ...] = ("silver", "gold")) -> int:
    """Borra los checkpoints de las capas indicadas (para --reprocess)."""
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            "DELETE FROM meta.checkpoints WHERE split_part(nombre, '.', 1) = ANY(%s)",
            (list(layers),),
        )
        return cur.rowcount
