"""PostgreSQL connection management and schema execution for DataFlow warehouse."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import psycopg2
from psycopg2.extensions import connection as PgConnection
from psycopg2.extensions import cursor as PgCursor

from config.config import PROJECT_ROOT, WarehouseDBConfig, load_config
from src.utils.logger import get_logger

DEFAULT_SCHEMA_PATH = PROJECT_ROOT / "sql" / "schema.sql"


class DatabaseConnectionError(RuntimeError):
    """Raised when connecting to or executing DDL on the PostgreSQL warehouse fails."""


class WarehouseConnectionManager:
    """Manages transactional PostgreSQL connections to the DataFlow warehouse database."""

    def __init__(self, db_config: WarehouseDBConfig | None = None, log_level: str = "INFO") -> None:
        self.db_config = db_config or load_config().warehouse_db
        self.logger = get_logger("db_connection", log_level=log_level)

    @property
    def masked_dsn(self) -> str:
        """Return a safe connection string with credentials redacted."""
        return (
            f"postgresql://{self.db_config.user}:***@"
            f"{self.db_config.host}:{self.db_config.port}/{self.db_config.database}"
        )

    def connect(self) -> PgConnection:
        """Open a new psycopg2 connection to the warehouse database with autocommit disabled."""
        dsn_kwargs = dict(self.db_config.dsn_kwargs)
        # Omit empty password so OS/pgpass auth still works without sending blank secrets.
        if not dsn_kwargs.get("password"):
            dsn_kwargs.pop("password", None)

        try:
            conn = psycopg2.connect(connect_timeout=10, **dsn_kwargs)
            conn.autocommit = False
            return conn
        except psycopg2.Error as exc:
            raise DatabaseConnectionError(
                f"Failed to connect to PostgreSQL warehouse ({self.masked_dsn}): "
                f"{type(exc).__name__}"
            ) from exc

    @contextmanager
    def transaction(self) -> Iterator[tuple[PgConnection, PgCursor]]:
        """Provide an atomic transaction context that commits on success or rolls back on error."""
        conn = self.connect()
        cur = conn.cursor()
        try:
            yield conn, cur
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cur.close()
            conn.close()

    def check_connection(self) -> dict[str, str]:
        """Verify warehouse connectivity and return server/database metadata."""
        with self.transaction() as (_, cur):
            cur.execute(
                "SELECT current_database(), current_user, inet_server_addr()::text, "
                "inet_server_port(), version()"
            )
            db_name, db_user, server_addr, server_port, pg_version = cur.fetchone()
            return {
                "database": str(db_name),
                "user": str(db_user),
                "server_addr": str(server_addr or self.db_config.host),
                "server_port": str(server_port or self.db_config.port),
                "version": str(pg_version),
            }

    def apply_schema(self, schema_path: Path | None = None) -> Path:
        """Execute DDL statements from sql/schema.sql atomically."""
        target_path = Path(schema_path) if schema_path else DEFAULT_SCHEMA_PATH
        if not target_path.exists():
            raise FileNotFoundError(f"Schema SQL file not found: {target_path}")

        ddl_sql = target_path.read_text(encoding="utf-8")
        with self.transaction() as (_, cur):
            cur.execute(ddl_sql)

        self.logger.info(
            "Applied warehouse schema from %s to %s",
            target_path.name,
            self.masked_dsn,
        )
        return target_path

    def get_table_counts(self) -> dict[str, int]:
        """Return current row counts for all warehouse tables."""
        tables = (
            "customers",
            "products",
            "sales_transactions",
            "staging_sales_transactions",
            "pipeline_audit",
        )
        counts: dict[str, int] = {}
        with self.transaction() as (_, cur):
            for tbl in tables:
                cur.execute(f"SELECT COUNT(*) FROM {tbl}")  # noqa: S608 - fixed allowlist
                counts[tbl] = int(cur.fetchone()[0])
        return counts
