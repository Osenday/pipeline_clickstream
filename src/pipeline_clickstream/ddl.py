"""Aplica sql/ddl/*.sql en orden. Todos los DDL son idempotentes (IF NOT EXISTS, ON CONFLICT)."""

from __future__ import annotations

from .config import settings
from .db import transaction


def ddl_files() -> list:
    return sorted((settings.sql_dir / "ddl").glob("*.sql"))


def apply_ddl() -> list[str]:
    """Ejecuta cada archivo DDL en su propia transacción. Devuelve los nombres aplicados."""
    password = settings.metabase_ro_password.replace("'", "''")
    aplicados = []
    for path in ddl_files():
        sql = path.read_text(encoding="utf-8").replace("{{METABASE_RO_PASSWORD}}", password)
        with transaction() as conn, conn.cursor() as cur:
            cur.execute(sql)
        aplicados.append(path.name)
    return aplicados
