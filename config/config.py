"""Centralized configuration loader for DataFlow ETL Pipeline.

Maintains strictly independent connection settings for:
1. DataFlow Warehouse PostgreSQL database (dataflow_dw)
2. Apache Airflow Metadata PostgreSQL database (airflow_db)
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote_plus

from dotenv import load_dotenv

# Project root is the parent directory of config/
PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _resolve_path(raw_value: str, base_dir: Path = PROJECT_ROOT) -> Path:
    """Resolve relative paths against PROJECT_ROOT while preserving absolute paths."""
    candidate = Path(raw_value)
    return candidate if candidate.is_absolute() else (base_dir / candidate).resolve()


@dataclass(frozen=True)
class PathConfig:
    """Filesystem paths used by the ETL stages."""

    project_root: Path
    source_excel_path: Path
    raw_dir: Path
    processed_dir: Path
    quarantine_dir: Path
    reports_dir: Path
    logs_dir: Path

    def ensure_directories(self) -> None:
        """Create required runtime directories if they do not exist."""
        for directory in (
            self.raw_dir,
            self.processed_dir,
            self.quarantine_dir,
            self.reports_dir,
            self.logs_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)


@dataclass(frozen=True)
class WarehouseDBConfig:
    """Connection settings for the DataFlow analytics warehouse database."""

    host: str
    port: int
    database: str
    user: str
    password: str
    schema: str = "public"

    @property
    def sqlalchemy_url(self) -> str:
        """Return SQLAlchemy psycopg2 connection URI."""
        encoded_user = quote_plus(self.user)
        encoded_pw = quote_plus(self.password)
        return f"postgresql+psycopg2://{encoded_user}:{encoded_pw}@{self.host}:{self.port}/{self.database}"

    @property
    def dsn_kwargs(self) -> dict[str, str | int]:
        """Return keyword arguments suitable for psycopg2.connect()."""
        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.database,
            "user": self.user,
            "password": self.password,
        }


@dataclass(frozen=True)
class AirflowDBConfig:
    """Connection settings for the separate Airflow metadata database."""

    host: str
    port: int
    database: str
    user: str
    password: str

    @property
    def sqlalchemy_url(self) -> str:
        """Return SQLAlchemy psycopg2 connection URI for Airflow metadata."""
        encoded_user = quote_plus(self.user)
        encoded_pw = quote_plus(self.password)
        return f"postgresql+psycopg2://{encoded_user}:{encoded_pw}@{self.host}:{self.port}/{self.database}"


@dataclass(frozen=True)
class SparkConfig:
    """PySpark embedded execution settings."""

    app_name: str
    master: str
    driver_memory: str
    shuffle_partitions: int


@dataclass(frozen=True)
class PipelineConfig:
    """Top-level configuration container for DataFlow."""

    environment: str
    log_level: str
    paths: PathConfig
    warehouse_db: WarehouseDBConfig
    airflow_db: AirflowDBConfig
    spark: SparkConfig


def load_config(env_file: str | Path | None = None) -> PipelineConfig:
    """Load pipeline configuration from environment variables and optional .env file."""
    target_env = Path(env_file) if env_file else (PROJECT_ROOT / ".env")
    if target_env.exists():
        load_dotenv(dotenv_path=target_env, override=False)

    paths = PathConfig(
        project_root=PROJECT_ROOT,
        source_excel_path=Path(os.getenv("RAW_SOURCE_EXCEL_PATH", r"D:\Online Retail.xlsx")),
        raw_dir=_resolve_path(os.getenv("RAW_DATA_DIR", "data/raw")),
        processed_dir=_resolve_path(os.getenv("PROCESSED_DATA_DIR", "data/processed")),
        quarantine_dir=_resolve_path(os.getenv("QUARANTINE_DATA_DIR", "data/quarantine")),
        reports_dir=_resolve_path(os.getenv("REPORTS_DIR", "reports")),
        logs_dir=_resolve_path(os.getenv("LOGS_DIR", "logs")),
    )

    warehouse_db = WarehouseDBConfig(
        host=os.getenv("WAREHOUSE_DB_HOST", "localhost"),
        port=int(os.getenv("WAREHOUSE_DB_PORT", "5432")),
        database=os.getenv("WAREHOUSE_DB_NAME", "dataflow_dw"),
        user=os.getenv("WAREHOUSE_DB_USER", "dataflow_user"),
        password=os.getenv("WAREHOUSE_DB_PASSWORD", ""),
        schema=os.getenv("WAREHOUSE_DB_SCHEMA", "public"),
    )

    airflow_db = AirflowDBConfig(
        host=os.getenv("AIRFLOW_DB_HOST", "localhost"),
        port=int(os.getenv("AIRFLOW_DB_PORT", "5432")),
        database=os.getenv("AIRFLOW_DB_NAME", "airflow_db"),
        user=os.getenv("AIRFLOW_DB_USER", "airflow_user"),
        password=os.getenv("AIRFLOW_DB_PASSWORD", ""),
    )

    spark = SparkConfig(
        app_name=os.getenv("SPARK_APP_NAME", "DataFlow_Sales_ETL"),
        master=os.getenv("SPARK_MASTER", "local[*]"),
        driver_memory=os.getenv("SPARK_DRIVER_MEMORY", "2g"),
        shuffle_partitions=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "8")),
    )

    return PipelineConfig(
        environment=os.getenv("DATAFLOW_ENV", "development"),
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        paths=paths,
        warehouse_db=warehouse_db,
        airflow_db=airflow_db,
        spark=spark,
    )
