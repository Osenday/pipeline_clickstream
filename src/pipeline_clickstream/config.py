"""Configuración central. Todo tiene un valor por defecto: .env es opcional."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

# Raíz del repo (src/pipeline_clickstream/config.py -> ../../)
REPO_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(REPO_ROOT / ".env", override=False)


def _env(name: str, default: str) -> str:
    value = os.getenv(name)
    return default if value is None or value == "" else value


def _path(name: str, default: str) -> Path:
    p = Path(_env(name, default))
    return p if p.is_absolute() else (REPO_ROOT / p)


@dataclass(frozen=True)
class Settings:
    # PostgreSQL
    pg_user: str = _env("POSTGRES_USER", "pipeline")
    pg_password: str = _env("POSTGRES_PASSWORD", "pipeline")
    pg_db: str = _env("POSTGRES_DB", "clickstream")
    pg_host: str = _env("POSTGRES_HOST", "localhost")
    pg_port: int = int(_env("POSTGRES_PORT", "5432"))
    metabase_ro_password: str = _env("METABASE_RO_PASSWORD", "metabase_ro")

    # Kafka
    kafka_bootstrap: str = _env("KAFKA_BOOTSTRAP", "localhost:9094")
    kafka_topic: str = _env("KAFKA_TOPIC", "eventos_navegacion")

    # Fuente
    hf_dataset: str = _env(
        "HF_DATASET", "kevykibbz/ecommerce-behavior-data-from-multi-category-store_oct-nov_2019"
    )
    hf_parquet_file: str = _env("HF_PARQUET_FILE", "0000.parquet")
    batch_max_rows: int = int(_env("BATCH_MAX_ROWS", "0"))

    # Flujo continuo
    producer_events_per_sec: float = float(_env("PRODUCER_EVENTS_PER_SEC", "20"))
    consumer_flush_messages: int = int(_env("CONSUMER_FLUSH_MESSAGES", "1000"))
    consumer_flush_seconds: float = float(_env("CONSUMER_FLUSH_SECONDS", "60"))
    consumer_idle_flush_seconds: float = float(_env("CONSUMER_IDLE_FLUSH_SECONDS", "15"))

    # Orquestación
    loop_seconds: int = int(_env("LOOP_SECONDS", "300"))

    # Metabase
    metabase_url: str = _env("METABASE_URL", "http://localhost:3000")
    metabase_db_host: str = _env("METABASE_DB_HOST", "postgres")  # cómo ve Metabase a Postgres
    metabase_db_port: int = int(_env("METABASE_DB_PORT", "5432"))
    mb_admin_email: str = _env("MB_ADMIN_EMAIL", "gerente@clickstream.local")
    mb_admin_password: str = _env("MB_ADMIN_PASSWORD", "Clickstream-2026!")

    # Rutas
    data_dir: Path = _path("DATA_DIR", "data")
    log_dir: Path = _path("LOG_DIR", "logs")
    sql_dir: Path = REPO_ROOT / "sql"
    metabase_dir: Path = REPO_ROOT / "metabase"

    @property
    def landing_batch(self) -> Path:
        return self.data_dir / "landing" / "batch"

    @property
    def landing_stream(self) -> Path:
        return self.data_dir / "landing" / "stream"

    @property
    def hf_parquet_url(self) -> str:
        return (
            f"https://huggingface.co/datasets/{self.hf_dataset}/resolve/"
            f"refs%2Fconvert%2Fparquet/default/partial-train/{self.hf_parquet_file}"
        )

    @property
    def hf_rows_url(self) -> str:
        return "https://datasets-server.huggingface.co/rows"

    @property
    def hf_size_url(self) -> str:
        return f"https://datasets-server.huggingface.co/size?dataset={self.hf_dataset}"

    @property
    def sqlalchemy_url(self) -> str:
        return (
            f"postgresql+psycopg2://{self.pg_user}:{self.pg_password}"
            f"@{self.pg_host}:{self.pg_port}/{self.pg_db}"
        )


settings = Settings()
