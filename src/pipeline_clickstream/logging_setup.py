"""Logs en consola y en archivo con rotación diaria (14 días). Formato clave=valor."""

from __future__ import annotations

import logging
import sys
import time
from logging.handlers import TimedRotatingFileHandler

from .config import settings

_FMT = "%(asctime)s.%(msecs)03dZ | %(levelname)-5s | %(name)s | %(message)s"
_DATEFMT = "%Y-%m-%dT%H:%M:%S"


def get_logger(name: str) -> logging.Logger:
    """Devuelve un logger que escribe en consola y en logs/<name>.log."""
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)
    logger.propagate = False

    formatter = logging.Formatter(_FMT, _DATEFMT)
    formatter.converter = time.gmtime  # siempre UTC

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(formatter)
    logger.addHandler(console)

    settings.log_dir.mkdir(parents=True, exist_ok=True)
    file_handler = TimedRotatingFileHandler(
        settings.log_dir / f"{name}.log", when="midnight", backupCount=14, utc=True, encoding="utf-8"
    )
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)
    return logger


def kv(**fields: object) -> str:
    """Formatea campos como 'k1=v1 k2=v2' para poder filtrar con grep."""
    return " ".join(f"{k}={v}" for k, v in fields.items())
