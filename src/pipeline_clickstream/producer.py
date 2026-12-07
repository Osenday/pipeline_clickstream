"""Flujo continuo: pagina GET /rows de Hugging Face y publica cada fila en Kafka.

Punto de control: meta.checkpoints['producer_rows'] = siguiente offset a pedir. Solo avanza
cuando Kafka confirmó TODAS las filas de la página (acks=all + idempotencia). Si algo falla,
la página se repite: entrega at-least-once; silver deduplica por row_idx.
"""

from __future__ import annotations

import json
import signal
import time
from datetime import UTC, datetime

import requests
from confluent_kafka import KafkaException, Producer

from .config import settings
from .db import (
    LOCK_PRODUCER,
    get_checkpoint,
    raw_connection,
    set_checkpoint,
    transaction,
    try_advisory_lock,
    wait_for_db,
)
from .logging_setup import get_logger, kv

PAGE = 100  # máximo que acepta /rows
FUENTE_LIMITE_DEFAULT = 36_600_000

_stop = False


def _handle_stop(signum, frame):
    global _stop
    _stop = True


def _fuente_total(session: requests.Session, log) -> int:
    try:
        r = session.get(settings.hf_size_url, timeout=30)
        r.raise_for_status()
        return int(r.json()["size"]["dataset"]["num_rows"])
    except Exception as exc:
        log.warning(kv(paso="producer", evento="size_no_disponible", usando=FUENTE_LIMITE_DEFAULT, error=repr(exc)))
        return FUENTE_LIMITE_DEFAULT


def _get_rows(session: requests.Session, offset: int, length: int, log) -> list[dict]:
    """GET /rows con backoff exponencial (2 -> 60 s) en errores de red, 429 y 5xx."""
    espera = 2
    while not _stop:
        try:
            r = session.get(
                settings.hf_rows_url,
                params={"dataset": settings.hf_dataset, "config": "default", "split": "train",
                        "offset": offset, "length": length},
                timeout=30,
            )
            if r.status_code == 429 or r.status_code >= 500:
                raise requests.HTTPError(f"HTTP {r.status_code}")
            r.raise_for_status()
            return r.json().get("rows", [])
        except (requests.RequestException, ValueError) as exc:
            log.warning(kv(paso="producer", evento="reintento_http", offset=offset, espera_s=espera, error=repr(exc)))
            time.sleep(espera)
            espera = min(espera * 2, 60)
    return []


def run(max_rows: int | None = None, rate: float | None = None) -> int:
    log = get_logger("producer")
    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)
    rate = rate or settings.producer_events_per_sec

    wait_for_db()
    lock_conn = raw_connection(autocommit=True)
    if not try_advisory_lock(lock_conn, LOCK_PRODUCER):
        log.warning(kv(paso="producer", estado="OMITIDO_CANDADO", motivo="otro_producer_activo"))
        return 0

    producer = Producer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 50,
        "compression.type": "lz4",
        "client.id": "rees46-replay",
    })
    session = requests.Session()
    total = _fuente_total(session, log)
    log.info(kv(paso="producer", evento="inicio", topic=settings.kafka_topic, ritmo_ev_s=rate,
                max_rows=max_rows, filas_fuente=total))

    enviados = confirmados_total = fallidos_total = paginas = 0
    ultimo_resumen = time.monotonic()
    while not _stop:
        if max_rows is not None and enviados >= max_rows:
            break
        with transaction() as conn:
            cp = get_checkpoint(conn, "producer_rows")
        if cp is None:
            log.info(kv(paso="producer", evento="esperando_lote_inicial"))
            time.sleep(10)
            continue
        if cp >= total:
            log.info(kv(paso="producer", estado="fuente_agotada", checkpoint=cp))
            break

        length = min(PAGE, total - cp)
        if max_rows is not None:
            length = min(length, max_rows - enviados)
        t0 = time.monotonic()
        rows = _get_rows(session, cp, length, log)
        if not rows:
            continue
        extraido_en = datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")

        estado = {"ok": 0, "fallo": 0}

        def _on_delivery(err, msg):
            estado["fallo" if err else "ok"] += 1

        for item in rows:
            row = item.get("row", {})
            sobre = {"schema_version": 1, "fuente": "hf_rows", "row_idx": item.get("row_idx"),
                     "extraido_en": extraido_en, "row": row}
            key = (row.get("user_session") or "").encode()
            try:
                producer.produce(settings.kafka_topic, key=key, value=json.dumps(sobre).encode(),
                                 on_delivery=_on_delivery)
            except (BufferError, KafkaException):
                estado["fallo"] += 1
            producer.poll(0)
        pendientes = producer.flush(60)

        if estado["fallo"] == 0 and pendientes == 0 and estado["ok"] == len(rows):
            with transaction() as conn:
                set_checkpoint(conn, "producer_rows", cp + len(rows))
            enviados += len(rows)
            confirmados_total += estado["ok"]
            paginas += 1
        else:
            fallidos_total += estado["fallo"]
            log.warning(kv(paso="producer", evento="pagina_no_confirmada", offset=cp,
                           ok=estado["ok"], fallidos=estado["fallo"], pendientes=pendientes,
                           accion="se_repite_pagina"))
            time.sleep(5)
            continue

        if time.monotonic() - ultimo_resumen >= 30:
            log.info(kv(paso="producer", evento="avance", paginas=paginas, confirmados=confirmados_total,
                        fallidos=fallidos_total, checkpoint=cp + len(rows)))
            ultimo_resumen = time.monotonic()
        espera = len(rows) / rate - (time.monotonic() - t0)
        if espera > 0:
            time.sleep(espera)

    producer.flush(30)
    with transaction() as conn:
        cp_final = get_checkpoint(conn, "producer_rows")
    log.info(kv(paso="producer", evento="RESUMEN", paginas=paginas, confirmados=confirmados_total,
                fallidos=fallidos_total, checkpoint=cp_final))
    lock_conn.close()
    return 0
