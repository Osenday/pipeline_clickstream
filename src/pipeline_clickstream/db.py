"""Conexiones a PostgreSQL y utilidades de puntos de control."""

from __future__ import annotations

import time
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg2
from psycopg2.extensions import connection as PgConnection
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

from .config import settings

_engine: Engine | None = None


def engine() -> Engine:
    global _engine
    if _engine is None:
        _engine = create_engine(settings.sqlalchemy_url, pool_pre_ping=True, pool_size=3)
    return _engine


def raw_connection(autocommit: bool = False) -> PgConnection:
    """Conexión psycopg2 dedicada (fuera del pool), para sesiones largas: candados y run_log."""
    conn = psycopg2.connect(
        host=settings.pg_host,
        port=settings.pg_port,
        user=settings.pg_user,
        password=settings.pg_password,
        dbname=settings.pg_db,
        application_name="pipeline-clickstream",
    )
    conn.autocommit = autocommit
    return conn


@contextmanager
def transaction() -> Iterator[PgConnection]:
    """Una transacción: COMMIT si todo sale bien, ROLLBACK si hay excepción."""
    pooled = engine().raw_connection()
    conn = pooled.driver_connection
    conn.autocommit = False
    try:
        yield conn
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        pooled.close()


def wait_for_db(timeout_s: int = 120) -> None:
    """Espera a que PostgreSQL acepte conexiones (útil al arrancar con Compose)."""
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            psycopg2.connect(
                host=settings.pg_host,
                port=settings.pg_port,
                user=settings.pg_user,
                password=settings.pg_password,
                dbname=settings.pg_db,
                connect_timeout=5,
            ).close()
            return
        except psycopg2.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def get_checkpoint(conn: PgConnection, nombre: str) -> int | None:
    with conn.cursor() as cur:
        cur.execute("SELECT valor FROM meta.checkpoints WHERE nombre = %s", (nombre,))
        row = cur.fetchone()
    return None if row is None else int(row[0])


def set_checkpoint(conn: PgConnection, nombre: str, valor: int) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO meta.checkpoints (nombre, valor, actualizado_en)
            VALUES (%s, %s, now())
            ON CONFLICT (nombre) DO UPDATE
              SET valor = EXCLUDED.valor, actualizado_en = now()
            """,
            (nombre, valor),
        )


def init_checkpoint_if_missing(conn: PgConnection, nombre: str, valor: int) -> bool:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO meta.checkpoints (nombre, valor, actualizado_en)
            VALUES (%s, %s, now()) ON CONFLICT (nombre) DO NOTHING
            """,
            (nombre, valor),
        )
        return cur.rowcount == 1


def try_advisory_lock(conn: PgConnection, key: int) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (key,))
        return bool(cur.fetchone()[0])


# Llaves de candado (pg_advisory_lock)
LOCK_PIPELINE = 820_001
LOCK_PRODUCER = 820_002
