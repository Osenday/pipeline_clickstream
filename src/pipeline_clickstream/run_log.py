"""Registro de corridas: una fila por paso en meta.run_log + una línea en el log de archivo.

Usa una conexión propia en autocommit, separada de las transacciones de cada paso: así el
registro de un paso que falla (y hace ROLLBACK) sí queda guardado.
"""

from __future__ import annotations

import json
import logging
import time
import traceback
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from .db import raw_connection
from .logging_setup import kv


@dataclass
class Paso:
    nombre: str
    leidas: int = 0
    escritas: int = 0
    rechazadas: int = 0
    estado: str = "OK"
    error: str | None = None
    detalle: dict[str, Any] = field(default_factory=dict)


class RunLog:
    def __init__(self, run_id: str, logger: logging.Logger):
        self.run_id = run_id
        self.log = logger
        self._conn = None
        try:
            self._conn = raw_connection(autocommit=True)
        except Exception as exc:  # sin base: solo se registra en archivo
            self.log.error(kv(run_id=run_id[:8], paso="run_log", evento="sin_conexion", error=repr(exc)))

    def _exec(self, sql: str, params: tuple) -> Any:
        if self._conn is None:
            return None
        try:
            with self._conn.cursor() as cur:
                cur.execute(sql, params)
                return cur.fetchone() if cur.description else None
        except Exception as exc:
            self.log.error(kv(run_id=self.run_id[:8], paso="run_log", evento="no_registrado", error=repr(exc)))
            return None

    def registrar(self, paso: Paso, inicio: datetime, fin: datetime) -> None:
        dur = (fin - inicio).total_seconds()
        self._exec(
            """
            INSERT INTO meta.run_log (run_id, paso, inicio, fin, duracion_s, filas_leidas,
                                      filas_escritas, filas_rechazadas, estado, error, detalle)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (self.run_id, paso.nombre, inicio, fin, round(dur, 3), paso.leidas, paso.escritas,
             paso.rechazadas, paso.estado, paso.error, json.dumps(paso.detalle, default=str)),
        )
        nivel = logging.ERROR if paso.estado.startswith("FALLO") else (
            logging.WARNING if paso.estado not in ("OK", "OMITIDO") else logging.INFO)
        self.log.log(
            nivel,
            f"run_id={self.run_id[:8]} | paso={paso.nombre} | fin | "
            + kv(estado=paso.estado, leidas=paso.leidas, escritas=paso.escritas,
                 rechazadas=paso.rechazadas, dur_s=f"{dur:.2f}")
            + (f" | {kv(**{k: v for k, v in paso.detalle.items() if not isinstance(v, (dict, list))})}"
               if paso.detalle else "")
            + (f" | error={paso.error}" if paso.error else ""),
        )

    @contextmanager
    def paso(self, nombre: str) -> Iterator[Paso]:
        """Context manager: mide el paso y lo registra; si hay excepción, estado FALLO."""
        paso = Paso(nombre)
        inicio = datetime.now(UTC)
        t0 = time.monotonic()
        self.log.info(f"run_id={self.run_id[:8]} | paso={nombre} | inicio")
        try:
            yield paso
        except Exception as exc:
            paso.estado = "FALLO"
            paso.error = f"{type(exc).__name__}: {exc}"[:2000]
            self.log.error(
                f"run_id={self.run_id[:8]} | paso={nombre} | excepcion\n{traceback.format_exc()}"
            )
            raise
        finally:
            fin = datetime.now(UTC)
            paso.detalle.setdefault("dur_monotonic_s", round(time.monotonic() - t0, 3))
            self.registrar(paso, inicio, fin)

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
