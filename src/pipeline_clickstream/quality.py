"""Pruebas que buscan filas malas: cada sql/tests/tNN_*.sql es un SELECT que DEVUELVE las
filas malas. 0 filas = OK. Resultado y muestra (hasta 5 filas) en meta.test_results."""

from __future__ import annotations

import json
import logging
import re
import time
from dataclasses import dataclass
from pathlib import Path

from .config import settings
from .db import transaction
from .logging_setup import kv

_META = re.compile(r"^--\s*(severidad|descripcion)\s*:\s*(.+?)\s*$", re.MULTILINE)


@dataclass
class ResultadoPrueba:
    prueba: str
    descripcion: str
    severidad: str
    filas_malas: int
    resultado: str
    muestra: list


def test_files() -> list[Path]:
    return sorted((settings.sql_dir / "tests").glob("t*.sql"))


def _meta(text: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for k, v in _META.findall(text):
        out.setdefault(k, v)
    return out


def run(run_id: str, log: logging.Logger) -> list[ResultadoPrueba]:
    resultados: list[ResultadoPrueba] = []
    for path in test_files():
        text = path.read_text(encoding="utf-8")
        meta = _meta(text)
        severidad = meta.get("severidad", "bloqueante").lower()
        sql = text.strip().rstrip(";")
        t0 = time.monotonic()
        try:
            with transaction() as conn, conn.cursor() as cur:
                cur.execute(f"SELECT COALESCE(json_agg(q), '[]'::json) FROM (SELECT * FROM ({sql}) s LIMIT 5) q")
                muestra = cur.fetchone()[0]
                if muestra:
                    cur.execute(f"SELECT count(*) FROM ({sql}) s")
                    filas = int(cur.fetchone()[0])
                else:
                    filas = 0
            resultado = "OK" if filas == 0 else ("FALLA" if severidad == "bloqueante" else "ADVERTENCIA")
        except Exception as exc:  # una prueba que no corre cuenta como falla bloqueante
            filas, muestra, resultado = -1, [{"error": f"{type(exc).__name__}: {exc}"}], "ERROR"
        dur = round(time.monotonic() - t0, 3)
        r = ResultadoPrueba(path.stem, meta.get("descripcion", ""), severidad, filas, resultado, muestra)
        resultados.append(r)
        with transaction() as conn, conn.cursor() as cur:
            cur.execute(
                """INSERT INTO meta.test_results (run_id, prueba, descripcion, severidad, filas_malas,
                                                  resultado, muestra, duracion_s)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                (run_id, r.prueba, r.descripcion, r.severidad, r.filas_malas, r.resultado,
                 json.dumps(r.muestra, default=str), dur),
            )
        nivel = logging.INFO if resultado == "OK" else (logging.WARNING if resultado == "ADVERTENCIA" else logging.ERROR)
        log.log(nivel, f"run_id={run_id[:8]} | paso=quality | " + kv(prueba=r.prueba, resultado=resultado,
                                                                     filas_malas=filas, dur_s=dur))
    return resultados
