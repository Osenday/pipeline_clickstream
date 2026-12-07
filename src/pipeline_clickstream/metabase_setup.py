"""Aprovisiona Metabase por su API REST a partir de metabase/dashboard.json:

1. Primer arranque: crea la cuenta de administrador (MB_ADMIN_EMAIL / MB_ADMIN_PASSWORD).
2. Registra PostgreSQL con el usuario de solo lectura metabase_ro (esquemas gold y meta).
3. Crea una pregunta SQL por tarjeta y el tablero con su distribución.

Idempotente: si el tablero ya existe con ese nombre, no hace nada (usa --recrear para
borrarlo y volver a crearlo con la definición actual del repo).
"""

from __future__ import annotations

import json
import time

import requests

from .config import settings
from .db import transaction, wait_for_db
from .logging_setup import get_logger, kv

DB_NAME = "Clickstream DW"


class Metabase:
    def __init__(self, base: str):
        self.base = base.rstrip("/")
        self.s = requests.Session()

    def _req(self, method: str, path: str, **kw):
        r = self.s.request(method, f"{self.base}/api{path}", timeout=60, **kw)
        if r.status_code >= 400:
            raise RuntimeError(f"{method} {path} -> {r.status_code}: {r.text[:500]}")
        return r.json() if r.content else None

    def get(self, path, **kw):
        return self._req("GET", path, **kw)

    def post(self, path, body):
        return self._req("POST", path, json=body)

    def put(self, path, body):
        return self._req("PUT", path, json=body)

    def delete(self, path):
        return self._req("DELETE", path)


def _wait_health(mb: Metabase, log, timeout_s: int = 600) -> None:
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            if mb.s.get(f"{mb.base}/api/health", timeout=10).json().get("status") == "ok":
                return
        except Exception:
            pass
        if time.monotonic() > deadline:
            raise TimeoutError("Metabase no respondió /api/health")
        log.info(kv(paso="metabase_setup", evento="esperando_metabase"))
        time.sleep(5)


def _wait_role(log, timeout_s: int = 900) -> None:
    """Espera a que el pipeline haya creado el rol metabase_ro (primer `init`)."""
    wait_for_db(timeout_s=timeout_s)
    deadline = time.monotonic() + timeout_s
    while True:
        with transaction() as conn, conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'metabase_ro'")
            if cur.fetchone():
                return
        if time.monotonic() > deadline:
            raise TimeoutError("El rol metabase_ro no existe: corre `pipeline-clickstream init`")
        log.info(kv(paso="metabase_setup", evento="esperando_rol_metabase_ro"))
        time.sleep(5)


def _login(mb: Metabase, log) -> None:
    props = mb.get("/session/properties")
    if not props.get("has-user-setup"):
        token = props.get("setup-token")
        res = mb.post("/setup", {
            "token": token,
            "user": {"first_name": "Gerente", "last_name": "Clickstream",
                     "email": settings.mb_admin_email, "password": settings.mb_admin_password,
                     "site_name": "Clickstream"},
            "prefs": {"site_name": "Clickstream", "site_locale": "es", "allow_tracking": False},
        })
        log.info(kv(paso="metabase_setup", evento="admin_creado", email=settings.mb_admin_email))
        session_id = res["id"]
    else:
        res = mb.post("/session", {"username": settings.mb_admin_email, "password": settings.mb_admin_password})
        session_id = res["id"]
    mb.s.headers["X-Metabase-Session"] = session_id


def _database_id(mb: Metabase, log) -> int:
    data = mb.get("/database")
    dbs = data.get("data", data) if isinstance(data, dict) else data
    for db in dbs:
        if db.get("name") == DB_NAME:
            return int(db["id"])
    db = mb.post("/database", {
        "engine": "postgres",
        "name": DB_NAME,
        "details": {
            "host": settings.metabase_db_host,
            "port": settings.metabase_db_port,
            "dbname": settings.pg_db,
            "user": "metabase_ro",
            "password": settings.metabase_ro_password,
            "ssl": False,
            "schema-filters-type": "inclusion",
            "schema-filters-patterns": "gold,meta",
        },
        "is_full_sync": True,
    })
    log.info(kv(paso="metabase_setup", evento="base_registrada", id=db["id"]))
    return int(db["id"])


def _find_dashboard(mb: Metabase, nombre: str) -> dict | None:
    for d in mb.get("/dashboard") or []:
        if d.get("name") == nombre and not d.get("archived"):
            return d
    return None


def run(recrear: bool = False) -> str:
    log = get_logger("metabase_setup")
    spec = json.loads((settings.metabase_dir / "dashboard.json").read_text(encoding="utf-8"))
    mb = Metabase(settings.metabase_url)
    _wait_health(mb, log)
    _wait_role(log)
    _login(mb, log)
    db_id = _database_id(mb, log)

    existente = _find_dashboard(mb, spec["nombre"])
    if existente and not recrear:
        url = f"{settings.metabase_url}/dashboard/{existente['id']}"
        log.info(kv(paso="metabase_setup", evento="tablero_existente", url=url))
        return url
    if existente and recrear:
        detalle = mb.get(f"/dashboard/{existente['id']}")
        for dc in detalle.get("dashcards", []):
            if dc.get("card_id"):
                mb.put(f"/card/{dc['card_id']}", {"archived": True})
        mb.put(f"/dashboard/{existente['id']}", {"archived": True})
        log.info(kv(paso="metabase_setup", evento="tablero_archivado", id=existente["id"]))

    dash = mb.post("/dashboard", {"name": spec["nombre"], "description": spec.get("descripcion")})
    dashcards = []
    for i, t in enumerate(spec["tarjetas"], start=1):
        lay = t["layout"]
        if t.get("tipo") == "texto":
            dashcards.append({
                "id": -i, "card_id": None, **lay, "parameter_mappings": [],
                "visualization_settings": {
                    "virtual_card": {"name": None, "display": "text", "visualization_settings": {},
                                     "dataset_query": {}, "archived": False},
                    "text": t["texto"],
                },
            })
            continue
        card = mb.post("/card", {
            "name": t["nombre"],
            "display": t["display"],
            "visualization_settings": t.get("visualizacion", {}),
            "dataset_query": {"type": "native", "native": {"query": t["sql"]}, "database": db_id},
        })
        dashcards.append({"id": -i, "card_id": card["id"], **lay, "parameter_mappings": [],
                          "visualization_settings": {}})
    mb.put(f"/dashboard/{dash['id']}", {"dashcards": dashcards, "tabs": []})
    url = f"{settings.metabase_url}/dashboard/{dash['id']}"
    log.info(kv(paso="metabase_setup", evento="tablero_creado", tarjetas=len(dashcards), url=url))
    return url
