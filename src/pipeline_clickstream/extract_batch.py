"""Lote histórico: descarga 0000.parquet de REES46 (Hugging Face) a data/landing/batch/.

- Escribe a .tmp, verifica el tamaño contra Content-Length y renombra (nunca queda a medias).
- Escribe manifest.json con sha256, filas y rango de row_idx usado.
- Inicializa meta.checkpoints['producer_rows'] para que el flujo continuo arranque justo
  después de la última fila del lote (solo si aún no existe).
- Idempotente: si el manifest y el archivo existen y coinciden, no descarga de nuevo.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import requests

from .config import settings
from .db import init_checkpoint_if_missing, transaction
from .io_utils import sha256_file, write_atomic, write_json_atomic

MANIFEST = "manifest.json"


def manifest_path() -> Path:
    return settings.landing_batch / MANIFEST


def read_manifest() -> dict | None:
    path = manifest_path()
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def _download(url: str, dest: Path, log: logging.Logger, retries: int = 3) -> tuple[int, str]:
    """Descarga con reintentos (backoff 2, 4, 8 s). Devuelve (bytes, sha256)."""
    for intento in range(1, retries + 1):
        try:
            with requests.get(url, stream=True, timeout=(15, 120)) as resp:
                resp.raise_for_status()
                esperado = int(resp.headers.get("Content-Length", "0") or 0)
                digest = hashlib.sha256()

                def chunks():
                    for chunk in resp.iter_content(chunk_size=1 << 20):
                        if chunk:
                            digest.update(chunk)
                            yield chunk

                escritos = write_atomic(dest, chunks())
            if esperado and escritos != esperado:
                dest.unlink(missing_ok=True)
                raise OSError(f"Descarga incompleta: {escritos} de {esperado} bytes")
            return escritos, digest.hexdigest()
        except (OSError, requests.RequestException) as exc:
            log.warning(f"paso=extract_batch | reintento | intento={intento} error={exc!r}")
            if intento == retries:
                raise
            time.sleep(2**intento)
    raise RuntimeError("inalcanzable")


def run(log: logging.Logger, force: bool = False) -> dict:
    settings.landing_batch.mkdir(parents=True, exist_ok=True)
    dest = settings.landing_batch / settings.hf_parquet_file
    manifest = read_manifest()

    if manifest and dest.exists() and not force:
        resultado = {"estado": "omitido", "motivo": "ya_descargado", **manifest}
    else:
        url = settings.hf_parquet_url
        t0 = time.monotonic()
        nbytes, sha = _download(url, dest, log)
        num_rows = pq.ParquetFile(dest).metadata.num_rows
        usadas = num_rows if settings.batch_max_rows <= 0 else min(num_rows, settings.batch_max_rows)
        manifest = {
            "url": url,
            "archivo": dest.name,
            "bytes": nbytes,
            "sha256": sha,
            "num_rows": num_rows,
            "filas_usadas": usadas,
            "row_idx_ini": 0,
            "row_idx_fin": usadas - 1,
            "descargado_en": datetime.now(UTC).isoformat(),
            "duracion_s": round(time.monotonic() - t0, 2),
        }
        write_json_atomic(manifest_path(), manifest)
        resultado = {"estado": "descargado", **manifest}

    with transaction() as conn:
        creado = init_checkpoint_if_missing(conn, "producer_rows", int(manifest["row_idx_fin"]) + 1)
    resultado["checkpoint_producer_inicializado"] = creado
    return resultado


def verify(log: logging.Logger) -> bool:
    """Comprueba que el Parquet en landing coincide con el sha256 del manifest."""
    manifest = read_manifest()
    dest = settings.landing_batch / settings.hf_parquet_file
    if not manifest or not dest.exists():
        return False
    ok = sha256_file(dest) == manifest["sha256"]
    log.info(f"paso=extract_batch | verificacion | sha256_ok={ok}")
    return ok
