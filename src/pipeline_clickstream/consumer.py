"""Kafka -> data/landing/stream/fecha=YYYY-MM-DD/eventos_p<part>_o<ini>-<fin>.jsonl

Escribe el valor ORIGINAL de cada mensaje (una línea por mensaje) y solo después confirma
los offsets en Kafka. Orden estricto: .tmp -> fsync -> rename -> commit. Si el proceso muere
antes del commit, Kafka reentrega desde el último offset confirmado; el archivo nuevo puede
traslaparse con uno ya escrito, y silver lo deduplica por row_idx.

Vacía el buffer cada CONSUMER_FLUSH_MESSAGES mensajes, cada CONSUMER_FLUSH_SECONDS segundos,
o tras CONSUMER_IDLE_FLUSH_SECONDS sin mensajes nuevos (lo que ocurra primero).
"""

from __future__ import annotations

import signal
import time
from collections import defaultdict
from datetime import UTC, datetime

from confluent_kafka import Consumer, KafkaError

from .config import settings
from .io_utils import write_atomic, write_json_atomic
from .logging_setup import get_logger, kv

_stop = False


def _handle_stop(signum, frame):
    global _stop
    _stop = True


def run() -> int:
    log = get_logger("consumer")
    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": "landing-writer",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "client.id": "landing-writer",
    })
    buffers: dict[int, list[tuple[int, bytes]]] = defaultdict(list)
    estado = {"ultimo_flush": time.monotonic(), "ultimo_msg": time.monotonic(), "archivos": 0, "mensajes": 0}

    def total() -> int:
        return sum(len(v) for v in buffers.values())

    def flush(motivo: str) -> None:
        n = total()
        if n == 0:
            estado["ultimo_flush"] = time.monotonic()
            return
        fecha = datetime.now(UTC).strftime("%Y-%m-%d")
        carpeta = settings.landing_stream / f"fecha={fecha}"
        rangos = []
        for particion, msgs in sorted(buffers.items()):
            if not msgs:
                continue
            ini, fin = msgs[0][0], msgs[-1][0]
            nombre = f"eventos_p{particion}_o{ini:012d}-{fin:012d}"
            write_json_atomic(carpeta / f"{nombre}.meta.json", {
                "topic": settings.kafka_topic,
                "particion": particion,
                "offset_ini": ini,
                "offset_fin": fin,
                "offsets": [o for o, _ in msgs],
                "escrito_en": datetime.now(UTC).isoformat(),
            })
            write_atomic(carpeta / f"{nombre}.jsonl", (v + b"\n" for _, v in msgs))
            rangos.append(f"p{particion}:{ini}-{fin}")
            estado["archivos"] += 1
        consumer.commit(asynchronous=False)  # solo después de persistir
        estado["mensajes"] += n
        log.info(kv(paso="consumer", evento="flush", motivo=motivo, mensajes=n, rangos=",".join(rangos),
                    archivos_total=estado["archivos"], mensajes_total=estado["mensajes"]))
        buffers.clear()
        estado["ultimo_flush"] = time.monotonic()

    def on_revoke(cons, particiones):
        flush("rebalanceo")

    consumer.subscribe([settings.kafka_topic], on_revoke=on_revoke)
    log.info(kv(paso="consumer", evento="inicio", topic=settings.kafka_topic, grupo="landing-writer",
                bootstrap=settings.kafka_bootstrap))
    try:
        while not _stop:
            msg = consumer.poll(1.0)
            ahora = time.monotonic()
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        log.warning(kv(paso="consumer", evento="error_kafka", error=msg.error()))
                else:
                    buffers[msg.partition()].append((msg.offset(), msg.value()))
                    estado["ultimo_msg"] = ahora
            n = total()
            if n >= settings.consumer_flush_messages:
                flush("mensajes")
            elif n and ahora - estado["ultimo_flush"] >= settings.consumer_flush_seconds:
                flush("tiempo")
            elif n and ahora - estado["ultimo_msg"] >= settings.consumer_idle_flush_seconds:
                flush("inactividad")
    finally:
        flush("cierre")
        consumer.close()
        log.info(kv(paso="consumer", evento="cierre", archivos_total=estado["archivos"],
                    mensajes_total=estado["mensajes"]))
    return 0
