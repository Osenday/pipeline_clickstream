"""Escritura atómica y utilidades de archivos de landing."""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Iterable
from pathlib import Path


def write_atomic(path: Path, chunks: Iterable[bytes]) -> int:
    """Escribe en <path>.tmp, hace fsync y renombra. Nunca deja un archivo a medias.

    Devuelve los bytes escritos. Si algo falla, borra el .tmp y relanza la excepción.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    written = 0
    try:
        with open(tmp, "wb") as fh:
            for chunk in chunks:
                fh.write(chunk)
                written += len(chunk)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        if tmp.exists():
            tmp.unlink()
        raise
    return written


def write_json_atomic(path: Path, obj: object) -> None:
    write_atomic(path, [json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")])


def sha256_file(path: Path, block: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while chunk := fh.read(block):
            h.update(chunk)
    return h.hexdigest()


def rel_landing(path: Path, landing_root: Path) -> str:
    """Ruta relativa con '/' para usarla como llave en meta.archivos_procesados."""
    return path.relative_to(landing_root).as_posix()
