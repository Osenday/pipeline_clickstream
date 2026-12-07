"""Landing -> bronze.eventos_raw, sin transformar (todo como texto).

Punto de control: meta.archivos_procesados. Cada archivo se carga en UNA transacción junto
con su registro como procesado: si algo falla, ROLLBACK y la siguiente corrida lo repite.
"""

from __future__ import annotations

import io
import json
import logging
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .config import settings
from .db import transaction
from .extract_batch import read_manifest
from .io_utils import rel_landing, sha256_file

SRC_COLS = ["event_time", "event_type", "product_id", "category_id", "category_code", "brand",
            "price", "user_id", "user_session"]
BRONZE_COLS = ["row_idx", "fuente", "archivo_origen", "kafka_particion", "kafka_offset",
               "extraido_en", *SRC_COLS, "payload_invalido", "payload_texto", "run_id"]
CHUNK_ROWS = 200_000


@dataclass
class ResultadoCarga:
    archivos: int = 0
    filas: int = 0
    lineas_invalidas: int = 0
    por_archivo: dict[str, int] = field(default_factory=dict)


def _landing_root() -> Path:
    return settings.data_dir / "landing"


def pending_files() -> list[Path]:
    """Archivos de landing aún no cargados: primero el lote, luego el flujo en orden de nombre."""
    root = _landing_root()
    candidatos: list[Path] = []
    manifest = read_manifest()
    if manifest:
        parquet = settings.landing_batch / manifest["archivo"]
        if parquet.exists():
            candidatos.append(parquet)
    if settings.landing_stream.exists():
        candidatos.extend(sorted(settings.landing_stream.rglob("*.jsonl")))
    with transaction() as conn, conn.cursor() as cur:
        cur.execute("SELECT archivo FROM meta.archivos_procesados")
        hechos = {r[0] for r in cur.fetchall()}
    return [p for p in candidatos if rel_landing(p, root) not in hechos]


def _copy(cur, df: pd.DataFrame) -> None:
    buf = io.StringIO()
    df[BRONZE_COLS].to_csv(buf, index=False, header=False)
    buf.seek(0)
    cur.copy_expert(
        f"COPY bronze.eventos_raw ({', '.join(BRONZE_COLS)}) FROM STDIN WITH (FORMAT csv)", buf
    )


def _txt(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, float):
        return repr(value)
    return str(value)


def _load_parquet(cur, path: Path, archivo: str, run_id: str) -> int:
    manifest = read_manifest() or {}
    limite = int(manifest.get("filas_usadas", 0)) or None
    base = int(manifest.get("row_idx_ini", 0))
    pf = pq.ParquetFile(path)
    offset = 0
    for batch in pf.iter_batches(batch_size=CHUNK_ROWS, columns=SRC_COLS):
        if limite is not None and offset >= limite:
            break
        take = batch.num_rows if limite is None else min(batch.num_rows, limite - offset)
        table = pa.Table.from_batches([batch.slice(0, take)])
        # Todo a texto, tal como viene (bronze no tipa).
        table = pa.table({c: pc.cast(table[c], pa.string()) for c in SRC_COLS})
        df = table.to_pandas()
        df["row_idx"] = range(base + offset, base + offset + take)
        df["fuente"] = "hf_parquet"
        df["archivo_origen"] = archivo
        df["kafka_particion"] = None
        df["kafka_offset"] = None
        df["extraido_en"] = manifest.get("descargado_en")
        df["payload_invalido"] = False
        df["payload_texto"] = None
        df["run_id"] = run_id
        _copy(cur, df)
        offset += take
    return offset


def _load_jsonl(cur, path: Path, archivo: str, run_id: str) -> tuple[int, int]:
    meta_path = path.with_name(path.name[: -len(".jsonl")] + ".meta.json")
    meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.exists() else {}
    offsets = meta.get("offsets") or []
    particion = meta.get("particion")
    filas, invalidas = [], 0
    with open(path, encoding="utf-8") as fh:
        for i, line in enumerate(fh):
            line = line.rstrip("\n")
            if not line.strip():
                continue
            base = {
                "archivo_origen": archivo,
                "kafka_particion": particion,
                "kafka_offset": offsets[i] if i < len(offsets) else None,
                "run_id": run_id,
            }
            try:
                env = json.loads(line)
                row = env["row"]
                if not isinstance(row, dict):
                    raise ValueError("row no es objeto")
            except (ValueError, KeyError, TypeError):
                invalidas += 1
                filas.append({**base, "row_idx": None, "fuente": "desconocida",
                              "payload_invalido": True, "payload_texto": line})
                continue
            filas.append({
                **base,
                "row_idx": env.get("row_idx"),
                "fuente": env.get("fuente", "hf_rows"),
                "extraido_en": env.get("extraido_en"),
                **{c: _txt(row.get(c)) for c in SRC_COLS},
                "payload_invalido": False,
                "payload_texto": None,
            })
    if filas:
        df = pd.DataFrame(filas)
        for col in BRONZE_COLS:
            if col not in df.columns:
                df[col] = None
        df["row_idx"] = df["row_idx"].astype("Int64")
        df["kafka_particion"] = df["kafka_particion"].astype("Int64")
        df["kafka_offset"] = df["kafka_offset"].astype("Int64")
        _copy(cur, df)
    return len(filas), invalidas


def run(run_id: str, log: logging.Logger) -> ResultadoCarga:
    res = ResultadoCarga()
    root = _landing_root()
    for path in pending_files():
        archivo = rel_landing(path, root)
        with transaction() as conn, conn.cursor() as cur:
            if path.suffix == ".parquet":
                n, inval = _load_parquet(cur, path, archivo, run_id), 0
            else:
                n, inval = _load_jsonl(cur, path, archivo, run_id)
            cur.execute(
                "INSERT INTO meta.archivos_procesados (archivo, sha256, filas, run_id) "
                "VALUES (%s, %s, %s, %s)",
                (archivo, sha256_file(path), n, run_id),
            )
        res.archivos += 1
        res.filas += n
        res.lineas_invalidas += inval
        res.por_archivo[archivo] = n
        log.info(f"run_id={run_id[:8]} | paso=load_bronze | archivo | archivo={archivo} filas={n} invalidas={inval}")
    return res
