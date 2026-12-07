"""Orquestador secuencial de una corrida:

    candado -> init (DDL) -> extract_batch (si falta) -> load_bronze -> silver -> gold
            -> quality -> huella de gold -> RESUMEN

Estados del RESUMEN: OK | OK_CON_ADVERTENCIAS | FALLO | FALLO_CALIDAD | OMITIDA_CANDADO.
Código de salida: 0 si OK/OK_CON_ADVERTENCIAS/OMITIDA_CANDADO, 1 en otro caso.
"""

from __future__ import annotations

import os
import signal
import subprocess
import time
import uuid
from datetime import UTC, datetime

from . import extract_batch, fingerprint, load_bronze, quality, runner
from .config import settings
from .db import (
    LOCK_PIPELINE,
    raw_connection,
    transaction,
    try_advisory_lock,
    wait_for_db,
)
from .ddl import apply_ddl
from .logging_setup import get_logger, kv
from .run_log import Paso, RunLog

_stop = False


def _handle_stop(signum, frame):
    global _stop
    _stop = True


def _git_hash() -> str:
    if os.getenv("GIT_COMMIT"):
        return os.environ["GIT_COMMIT"]
    try:
        return subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True,
                              timeout=5, cwd=settings.sql_dir.parent).stdout.strip() or "desconocido"
    except Exception:
        return "desconocido"


def run_once(reprocess: bool = False, force_batch: bool = False) -> int:
    log = get_logger("pipeline")
    run_id = str(uuid.uuid4())
    inicio = datetime.now(UTC)
    tag = run_id[:8]

    try:
        wait_for_db(timeout_s=60)
        lock_conn = raw_connection(autocommit=True)
    except Exception as exc:
        log.error(f"run_id={tag} | paso=pipeline | sin_base_de_datos | error={exc!r}")
        return 1

    rl = RunLog(run_id, log)
    if not try_advisory_lock(lock_conn, LOCK_PIPELINE):
        rl.registrar(Paso("RESUMEN", estado="OMITIDA_CANDADO", detalle={"motivo": "otra_corrida_activa"}),
                     inicio, datetime.now(UTC))
        lock_conn.close()
        rl.close()
        return 0

    log.info(f"run_id={tag} | paso=pipeline | inicio | " + kv(git=_git_hash(), reprocess=reprocess,
                                                            force_batch=force_batch))
    estado, error = "OK", None
    leidas = escritas = rechazadas = 0
    detalle: dict = {"git": _git_hash(), "reprocess": reprocess}
    try:
        with rl.paso("init") as p:
            p.detalle["ddl"] = ",".join(apply_ddl())
            if reprocess:
                p.detalle["checkpoints_borrados"] = runner.reset_checkpoints()

        try:
            with rl.paso("extract_batch") as p:
                res = extract_batch.run(log, force=force_batch)
                p.estado = "OMITIDO" if res["estado"] == "omitido" else "OK"
                p.escritas = 0 if p.estado == "OMITIDO" else int(res["filas_usadas"])
                p.detalle.update({k: res[k] for k in ("estado", "num_rows", "filas_usadas", "bytes", "sha256")
                                  if k in res})
        except Exception as exc:
            # Sin lote nuevo se puede seguir con lo que ya está en landing.
            estado, error = "FALLO", f"extract_batch: {exc!r}"

        with rl.paso("load_bronze") as p:
            res = load_bronze.run(run_id, log)
            p.leidas = p.escritas = res.filas
            p.detalle.update({"archivos": res.archivos, "lineas_invalidas": res.lineas_invalidas})
            if res.archivos == 0:
                p.detalle["nada_nuevo"] = True
            leidas = res.filas

        ok_silver, tot_silver = runner.run_layer("silver", run_id, rl, log)
        rechazadas = tot_silver.get("silver.eventos", {}).get("rechazadas", 0)
        ok_gold, tot_gold = (runner.run_layer("gold", run_id, rl, log) if ok_silver else (False, {}))
        escritas = tot_gold.get("gold.fact_eventos", {}).get("escritas", 0)
        if not (ok_silver and ok_gold):
            estado = "FALLO"
            error = error or "transformacion: ver pasos con estado FALLO en meta.run_log"

        with rl.paso("quality") as p:
            pruebas = quality.run(run_id, log)
            fallas = [r.prueba for r in pruebas if r.resultado in ("FALLA", "ERROR")]
            avisos = [r.prueba for r in pruebas if r.resultado == "ADVERTENCIA"]
            p.leidas = len(pruebas)
            p.escritas = sum(r.resultado == "OK" for r in pruebas)
            p.rechazadas = len(fallas) + len(avisos)
            p.detalle.update({"fallas": fallas, "advertencias": avisos})
            if fallas:
                p.estado = "FALLO_CALIDAD"
            elif avisos:
                p.estado = "OK_CON_ADVERTENCIAS"
        if estado == "OK" and fallas:
            estado = "FALLO_CALIDAD"
        elif estado == "OK" and avisos:
            estado = "OK_CON_ADVERTENCIAS"

        with rl.paso("huella_gold") as p:
            huella = fingerprint.calcular()
            p.detalle.update(huella)
            p.leidas = sum(t["filas"] for t in huella["tablas"].values())
            detalle["huella_gold"] = huella["global"]
            detalle["filas_gold"] = {t: v["filas"] for t, v in huella["tablas"].items()}
    except Exception as exc:
        estado, error = "FALLO", f"{type(exc).__name__}: {exc}"
    finally:
        fin = datetime.now(UTC)
        rl.registrar(Paso("RESUMEN", leidas=leidas, escritas=escritas, rechazadas=rechazadas,
                          estado=estado, error=error, detalle=detalle), inicio, fin)
        try:
            lock_conn.close()  # libera el candado
        except Exception:
            pass
        rl.close()
    return 0 if estado in ("OK", "OK_CON_ADVERTENCIAS") else 1


def run_loop(seconds: int, reprocess: bool = False, force_batch: bool = False) -> int:
    log = get_logger("pipeline")
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    log.info(kv(paso="pipeline", evento="loop", cada_s=seconds))
    primera = True
    codigo = 0
    while not _stop:
        try:
            codigo = run_once(reprocess=reprocess and primera, force_batch=force_batch and primera)
        except Exception as exc:  # el loop nunca muere por una corrida fallida
            log.error(kv(paso="pipeline", evento="corrida_fallida", error=repr(exc)))
            codigo = 1
        primera = False
        fin = time.monotonic() + seconds
        while not _stop and time.monotonic() < fin:
            time.sleep(1)
    return codigo


def status() -> str:
    """Resumen legible del estado: últimas corridas, checkpoints y filas por capa."""
    lineas = []
    with transaction() as conn, conn.cursor() as cur:
        cur.execute("""SELECT to_char(inicio, 'YYYY-MM-DD HH24:MI:SS'), left(run_id::text, 8), estado,
                              filas_leidas, filas_escritas, filas_rechazadas, duracion_s,
                              detalle->>'huella_gold'
                       FROM meta.run_log WHERE paso = 'RESUMEN' ORDER BY inicio DESC LIMIT 10""")
        lineas.append("Últimas corridas (UTC):")
        lineas.append(f"  {'inicio':19}  {'run_id':8}  {'estado':20} {'leidas':>9} {'escritas':>9} "
                      f"{'rechaz.':>8} {'dur_s':>7}  huella_gold")
        for r in cur.fetchall():
            lineas.append(f"  {r[0]}  {r[1]}  {r[2]:20} {r[3] or 0:>9} {r[4] or 0:>9} {r[5] or 0:>8} "
                          f"{float(r[6] or 0):>7.1f}  {r[7] or '-'}")
        cur.execute("SELECT nombre, valor, to_char(actualizado_en, 'YYYY-MM-DD HH24:MI:SS') "
                    "FROM meta.checkpoints ORDER BY nombre")
        lineas.append("Puntos de control:")
        for n, v, a in cur.fetchall():
            lineas.append(f"  {n:32} {v:>12}  ({a} UTC)")
        lineas.append("Filas por capa:")
        for tabla in ("bronze.eventos_raw", "silver.eventos", "silver.eventos_rechazados",
                      "gold.dim_categoria", "gold.dim_producto", "gold.dim_usuario", "gold.fact_eventos"):
            cur.execute(f"SELECT count(*) FROM {tabla}")
            lineas.append(f"  {tabla:32} {cur.fetchone()[0]:>12}")
    return "\n".join(lineas)
