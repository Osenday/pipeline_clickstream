"""CLI del pipeline: `pipeline-clickstream <comando>`."""

from __future__ import annotations

import argparse
import sys


def main(argv: list[str] | None = None) -> int:
    from .config import settings

    parser = argparse.ArgumentParser(
        prog="pipeline-clickstream",
        description="Pipeline Clickstream & E-commerce (REES46 -> bronze/silver/gold -> Metabase)",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_run = sub.add_parser("run", help="Una corrida completa (o en ciclo con --loop)")
    p_run.add_argument("--loop", nargs="?", type=int, const=settings.loop_seconds, default=None,
                       metavar="SEGUNDOS", help="Repetir cada N segundos (por defecto LOOP_SECONDS)")
    p_run.add_argument("--reprocess", action="store_true",
                       help="Borra los checkpoints de silver y gold y reprocesa todo bronze")
    p_run.add_argument("--force-batch", action="store_true", help="Vuelve a descargar el Parquet")

    sub.add_parser("init", help="Aplica el DDL (esquemas, tablas, dim_tiempo, rol de Metabase)")
    sub.add_parser("extract-batch", help="Descarga el lote histórico (Parquet) a landing")
    sub.add_parser("test", help="Corre las pruebas de filas malas (sql/tests) sin cargar datos")
    sub.add_parser("status", help="Últimas corridas, checkpoints y filas por capa")
    sub.add_parser("huella", help="Imprime la huella actual de gold")
    sub.add_parser("orden", help="Imprime el orden de ejecución resuelto de silver y gold")

    p_prod = sub.add_parser("producer", help="Flujo continuo: HF /rows -> Kafka")
    p_prod.add_argument("--max-rows", type=int, default=None, help="Detenerse tras N filas confirmadas")
    p_prod.add_argument("--rate", type=float, default=None, help="Eventos por segundo")

    sub.add_parser("consumer", help="Kafka -> landing (JSONL)")
    sub.add_parser("inject-bad", help="Escribe en landing un archivo con filas malas conocidas")

    p_mb = sub.add_parser("metabase-setup", help="Crea admin, conexión y tablero en Metabase")
    p_mb.add_argument("--recrear", action="store_true", help="Archiva el tablero existente y lo crea de nuevo")

    p_rb = sub.add_parser("rebuild", help="Vacía bronze/silver/gold y reconstruye todo desde landing")
    p_rb.add_argument("--si", action="store_true", help="Confirmación obligatoria")

    args = parser.parse_args(argv)

    if args.cmd == "run":
        from . import pipeline
        if args.loop:
            return pipeline.run_loop(args.loop, reprocess=args.reprocess, force_batch=args.force_batch)
        return pipeline.run_once(reprocess=args.reprocess, force_batch=args.force_batch)

    if args.cmd == "init":
        from .db import wait_for_db
        from .ddl import apply_ddl
        wait_for_db()
        print("DDL aplicado:", ", ".join(apply_ddl()))
        return 0

    if args.cmd == "extract-batch":
        from . import extract_batch
        from .ddl import apply_ddl
        from .logging_setup import get_logger
        apply_ddl()
        res = extract_batch.run(get_logger("pipeline"))
        print({k: v for k, v in res.items() if k != "url"})
        return 0

    if args.cmd == "test":
        import uuid

        from . import quality
        from .logging_setup import get_logger
        res = quality.run(str(uuid.uuid4()), get_logger("pipeline"))
        for r in res:
            print(f"{r.prueba:34} {r.severidad:11} {r.resultado:11} filas_malas={r.filas_malas}")
        return 1 if any(r.resultado in ("FALLA", "ERROR") for r in res) else 0

    if args.cmd == "status":
        from .pipeline import status
        print(status())
        return 0

    if args.cmd == "huella":
        import json

        from .fingerprint import calcular
        print(json.dumps(calcular(), indent=2))
        return 0

    if args.cmd == "orden":
        from .runner import load_layer
        for layer in ("silver", "gold"):
            print(f"{layer}:")
            for i, m in enumerate(load_layer(layer), 1):
                print(f"  {i}. {m.path.name:40} -> {m.table}   depende de: {', '.join(m.depends_on) or '-'}")
        return 0

    if args.cmd == "producer":
        from . import producer
        return producer.run(max_rows=args.max_rows, rate=args.rate)

    if args.cmd == "consumer":
        from . import consumer
        return consumer.run()

    if args.cmd == "inject-bad":
        from . import inject
        path, motivos = inject.run()
        print(f"Archivo inyectado: {path}\nMotivos esperados: {', '.join(motivos)}")
        print("Corre `pipeline-clickstream run` para cargarlo y revisa silver.eventos_rechazados.")
        return 0

    if args.cmd == "metabase-setup":
        from . import metabase_setup
        print("Tablero:", metabase_setup.run(recrear=args.recrear))
        return 0

    if args.cmd == "rebuild":
        if not args.si:
            print("Esto vacía bronze, silver y gold (no toca landing ni el historial de corridas). "
                  "Repite con --si para confirmar.")
            return 2
        from . import pipeline
        from .db import transaction
        from .ddl import apply_ddl
        apply_ddl()
        with transaction() as conn, conn.cursor() as cur:
            cur.execute("""TRUNCATE bronze.eventos_raw, silver.eventos, silver.eventos_rechazados,
                                    silver.categorias, silver.productos, silver.usuarios,
                                    gold.dim_categoria, gold.dim_producto, gold.dim_usuario,
                                    gold.fact_eventos, meta.archivos_procesados RESTART IDENTITY""")
            cur.execute("DELETE FROM meta.checkpoints WHERE nombre <> 'producer_rows'")
        return pipeline.run_once()

    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
