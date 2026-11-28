"""Step 4: Idempotent PostgreSQL warehouse loader with DQ gate enforcement.

Reads validated Phase 2 Parquet records only after confirming a PASSED Phase 3
Data Quality report, bulk-stages records into staging_sales_transactions,
performs atomic set-based upserts into customers, products, and
sales_transactions inside a single transaction, and logs batch execution
metrics in pipeline_audit.
"""

from __future__ import annotations

import csv
import io
import json
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from config.config import PipelineConfig, WarehouseDBConfig, load_config
from src.database.db_connection import WarehouseConnectionManager
from src.utils.logger import get_logger
from src.validation.validate import discover_latest_batch_id

_NULL_SENTINEL = "__DATAFLOW_NULL__"

STAGING_COLUMNS: tuple[str, ...] = (
    "batch_id",
    "transaction_id",
    "invoice_no",
    "stock_code",
    "customer_id",
    "transaction_type",
    "line_sequence",
    "description",
    "product_category",
    "quantity",
    "unit_price",
    "total_amount",
    "transaction_date",
    "country",
    "region",
    "is_unidentified_customer",
    "is_zero_unit_price",
    "source_file",
    "source_row_num",
    "transformed_at",
)


class WarehouseLoadError(RuntimeError):
    """Raised when warehouse loading fails."""


class DataQualityRejectedError(WarehouseLoadError):
    """Raised when the Data Quality report is missing or has FAILED status."""


@dataclass(frozen=True)
class LoadResult:
    """Summary of an idempotent warehouse batch load."""

    batch_id: str
    run_number: int
    status: str
    dq_status: str
    total_source_rows: int
    processed_records_count: int
    inserted_records_count: int
    updated_records_count: int
    unchanged_records_count: int
    rejected_records_count: int
    valid_sales_count: int
    cancellations_count: int
    unidentified_customers_count: int
    zero_unit_price_count: int
    exact_duplicates_count: int
    customers_upserted_count: int
    products_upserted_count: int
    duration_seconds: float
    dq_report_path: str
    loaded_at: str

    def to_dict(self) -> dict:
        """Return JSON-serializable summary dictionary."""
        return asdict(self)


def verify_dq_gate(batch_id: str, reports_dir: Path) -> tuple[dict, Path]:
    """Verify that a PASSED Phase 3 DQ report exists for batch_id before loading."""
    report_path = reports_dir / f"data_quality_report_{batch_id}.json"
    if not report_path.exists():
        raise DataQualityRejectedError(
            f"Refusing warehouse load: Data Quality report missing for batch '{batch_id}' "
            f"at {report_path}"
        )

    report = json.loads(report_path.read_text(encoding="utf-8"))
    dq_status = report.get("dq_status")
    failed_checks = int(report.get("failed_checks_count", -1))

    if dq_status != "PASSED" or failed_checks != 0:
        reasons = "; ".join(report.get("failure_reasons", []))
        raise DataQualityRejectedError(
            f"Refusing warehouse load for batch '{batch_id}': "
            f"DQ status is '{dq_status}' (failed_checks={failed_checks}). {reasons}"
        )

    return report, report_path


def _format_copy_value(value: object) -> str:
    """Format Python/PyArrow scalar value for PostgreSQL COPY CSV ingestion."""
    if value is None:
        return _NULL_SENTINEL
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S.%f")
    return str(value)


def _resolve_parquet_files(parquet_path: Path) -> list[Path]:
    """Resolve a Parquet file or Spark Parquet directory into sorted part files."""
    if parquet_path.is_dir():
        parts = sorted(
            p
            for p in parquet_path.iterdir()
            if p.is_file() and p.suffix == ".parquet" and not p.name.startswith(".")
        )
        if not parts:
            raise WarehouseLoadError(
                f"Parquet directory '{parquet_path}' contains no .parquet part files."
            )
        return parts
    return [parquet_path]


def _count_parquet_rows(parquet_path: Path) -> int:
    """Return total row count across a single Parquet file or Spark part directory."""
    return sum(pq.read_metadata(p).num_rows for p in _resolve_parquet_files(parquet_path))


def _copy_parquet_to_staging(
    cur,
    parquet_path: Path,
    batch_id_override: str | None = None,
    chunk_size: int = 50_000,
) -> int:
    """Stream Parquet batches into staging_sales_transactions using PostgreSQL COPY."""
    part_files = _resolve_parquet_files(parquet_path)
    first_file = pq.ParquetFile(part_files[0])
    available_cols = set(first_file.schema_arrow.names)
    missing = [c for c in STAGING_COLUMNS if c not in available_cols]
    if missing:
        raise WarehouseLoadError(
            f"Processed Parquet '{parquet_path.name}' missing required columns: {missing}"
        )

    copy_sql = (
        f"COPY staging_sales_transactions ({', '.join(STAGING_COLUMNS)}) "
        f"FROM STDIN WITH (FORMAT CSV, NULL '{_NULL_SENTINEL}')"
    )

    total_staged = 0
    for part_file in part_files:
        parquet_file = pq.ParquetFile(part_file)
        for record_batch in parquet_file.iter_batches(
            batch_size=chunk_size,
            columns=list(STAGING_COLUMNS),
        ):
            cols_py = {name: record_batch.column(name).to_pylist() for name in STAGING_COLUMNS}
            row_len = record_batch.num_rows
            if row_len == 0:
                continue

            buf = io.StringIO()
            writer = csv.writer(buf, lineterminator="\n")
            for idx in range(row_len):
                row = []
                for col_name in STAGING_COLUMNS:
                    val = (
                        batch_id_override
                        if (col_name == "batch_id" and batch_id_override)
                        else cols_py[col_name][idx]
                    )
                    row.append(_format_copy_value(val))
                writer.writerow(row)

            buf.seek(0)
            cur.copy_expert(copy_sql, buf)
            total_staged += row_len

    return total_staged


def _upsert_warehouse_from_staging(cur, batch_id: str) -> tuple[int, int, int, int]:
    """Execute set-based dimension & fact upserts from staging inside active transaction."""
    # 1. Upsert identified customers only (NULL customer_id preserved in fact table).
    cur.execute(
        """
        WITH customer_bounds AS (
            SELECT
                customer_id,
                MIN(transaction_date) AS first_seen_at,
                MAX(transaction_date) AS last_seen_at
            FROM staging_sales_transactions
            WHERE batch_id = %s AND customer_id IS NOT NULL
            GROUP BY customer_id
        ),
        latest_customer_geo AS (
            SELECT DISTINCT ON (customer_id)
                customer_id,
                country,
                region,
                batch_id
            FROM staging_sales_transactions
            WHERE batch_id = %s AND customer_id IS NOT NULL
            ORDER BY customer_id, transaction_date DESC, source_row_num DESC
        )
        INSERT INTO customers (
            customer_id, country, region, first_seen_at, last_seen_at, last_batch_id
        )
        SELECT
            g.customer_id,
            g.country,
            g.region,
            b.first_seen_at,
            b.last_seen_at,
            g.batch_id
        FROM latest_customer_geo g
        JOIN customer_bounds b ON b.customer_id = g.customer_id
        ON CONFLICT (customer_id) DO UPDATE SET
            country = EXCLUDED.country,
            region = EXCLUDED.region,
            first_seen_at = LEAST(customers.first_seen_at, EXCLUDED.first_seen_at),
            last_seen_at = GREATEST(customers.last_seen_at, EXCLUDED.last_seen_at),
            last_batch_id = EXCLUDED.last_batch_id,
            updated_at = CURRENT_TIMESTAMP;
        """,
        (batch_id, batch_id),
    )
    customers_upserted = max(cur.rowcount, 0)

    # 2. Upsert products dimension, preferring non-null descriptions.
    cur.execute(
        """
        INSERT INTO products (
            stock_code, description, product_category, latest_unit_price, last_batch_id
        )
        SELECT DISTINCT ON (stock_code)
            stock_code,
            description,
            product_category,
            unit_price AS latest_unit_price,
            batch_id
        FROM staging_sales_transactions
        WHERE batch_id = %s
        ORDER BY stock_code, (description IS NOT NULL) DESC, transaction_date DESC, source_row_num DESC
        ON CONFLICT (stock_code) DO UPDATE SET
            description = COALESCE(EXCLUDED.description, products.description),
            product_category = EXCLUDED.product_category,
            latest_unit_price = EXCLUDED.latest_unit_price,
            last_batch_id = EXCLUDED.last_batch_id,
            updated_at = CURRENT_TIMESTAMP;
        """,
        (batch_id,),
    )
    products_upserted = max(cur.rowcount, 0)

    # 3. Idempotent upsert into sales_transactions with exact insert vs update tracking.
    cur.execute(
        """
        WITH upserted AS (
            INSERT INTO sales_transactions (
                transaction_id,
                invoice_no,
                stock_code,
                customer_id,
                transaction_type,
                line_sequence,
                description,
                quantity,
                unit_price,
                total_amount,
                transaction_date,
                country,
                region,
                is_unidentified_customer,
                is_zero_unit_price,
                source_file,
                source_row_num,
                batch_id,
                transformed_at
            )
            SELECT
                transaction_id,
                invoice_no,
                stock_code,
                customer_id,
                transaction_type,
                line_sequence,
                description,
                quantity,
                unit_price,
                total_amount,
                transaction_date,
                country,
                region,
                is_unidentified_customer,
                is_zero_unit_price,
                source_file,
                source_row_num,
                batch_id,
                transformed_at
            FROM staging_sales_transactions
            WHERE batch_id = %s
            ON CONFLICT (transaction_id) DO UPDATE SET
                invoice_no = EXCLUDED.invoice_no,
                stock_code = EXCLUDED.stock_code,
                customer_id = EXCLUDED.customer_id,
                transaction_type = EXCLUDED.transaction_type,
                line_sequence = EXCLUDED.line_sequence,
                description = EXCLUDED.description,
                quantity = EXCLUDED.quantity,
                unit_price = EXCLUDED.unit_price,
                total_amount = EXCLUDED.total_amount,
                transaction_date = EXCLUDED.transaction_date,
                country = EXCLUDED.country,
                region = EXCLUDED.region,
                is_unidentified_customer = EXCLUDED.is_unidentified_customer,
                is_zero_unit_price = EXCLUDED.is_zero_unit_price,
                source_file = EXCLUDED.source_file,
                source_row_num = EXCLUDED.source_row_num,
                batch_id = EXCLUDED.batch_id,
                transformed_at = EXCLUDED.transformed_at,
                updated_at = CURRENT_TIMESTAMP
            WHERE (
                sales_transactions.invoice_no,
                sales_transactions.stock_code,
                sales_transactions.customer_id,
                sales_transactions.transaction_type,
                sales_transactions.line_sequence,
                sales_transactions.description,
                sales_transactions.quantity,
                sales_transactions.unit_price,
                sales_transactions.total_amount,
                sales_transactions.transaction_date,
                sales_transactions.country,
                sales_transactions.region,
                sales_transactions.source_file,
                sales_transactions.source_row_num
            ) IS DISTINCT FROM (
                EXCLUDED.invoice_no,
                EXCLUDED.stock_code,
                EXCLUDED.customer_id,
                EXCLUDED.transaction_type,
                EXCLUDED.line_sequence,
                EXCLUDED.description,
                EXCLUDED.quantity,
                EXCLUDED.unit_price,
                EXCLUDED.total_amount,
                EXCLUDED.transaction_date,
                EXCLUDED.country,
                EXCLUDED.region,
                EXCLUDED.source_file,
                EXCLUDED.source_row_num
            )
            RETURNING (xmax = 0) AS was_inserted
        )
        SELECT
            COALESCE(COUNT(*) FILTER (WHERE was_inserted), 0) AS inserted_count,
            COALESCE(COUNT(*) FILTER (WHERE NOT was_inserted), 0) AS updated_count
        FROM upserted;
        """,
        (batch_id,),
    )
    inserted_count, updated_count = (int(v) for v in cur.fetchone())
    return customers_upserted, products_upserted, inserted_count, updated_count


def _insert_audit_record(
    cur,
    *,
    batch_id: str,
    status: str,
    dq_status: str,
    total_source_rows: int,
    processed_records_count: int,
    inserted_records_count: int,
    updated_records_count: int,
    unchanged_records_count: int,
    rejected_records_count: int,
    valid_sales_count: int,
    cancellations_count: int,
    unidentified_customers_count: int,
    zero_unit_price_count: int,
    exact_duplicates_count: int,
    dq_report_path: str,
    duration_seconds: float,
    error_message: str | None = None,
) -> int:
    """Insert an execution audit entry and return its run_number."""
    cur.execute(
        "SELECT COALESCE(MAX(run_number), 0) + 1 FROM pipeline_audit WHERE batch_id = %s",
        (batch_id,),
    )
    run_number = int(cur.fetchone()[0])

    cur.execute(
        """
        INSERT INTO pipeline_audit (
            batch_id,
            run_number,
            status,
            dq_status,
            total_source_rows,
            processed_records_count,
            inserted_records_count,
            updated_records_count,
            unchanged_records_count,
            rejected_records_count,
            valid_sales_count,
            cancellations_count,
            unidentified_customers_count,
            zero_unit_price_count,
            exact_duplicates_count,
            dq_report_path,
            duration_seconds,
            error_message
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            batch_id,
            run_number,
            status,
            dq_status,
            total_source_rows,
            processed_records_count,
            inserted_records_count,
            updated_records_count,
            unchanged_records_count,
            rejected_records_count,
            valid_sales_count,
            cancellations_count,
            unidentified_customers_count,
            zero_unit_price_count,
            exact_duplicates_count,
            dq_report_path,
            round(duration_seconds, 3),
            error_message,
        ),
    )
    return run_number


def load_batch_to_postgres(
    batch_id: str | None = None,
    processed_path: Path | None = None,
    reports_dir: Path | None = None,
    db_config: WarehouseDBConfig | None = None,
    config: PipelineConfig | None = None,
    ensure_schema: bool = False,
) -> LoadResult:
    """Validate DQ gate and atomically upsert a transformed Parquet batch into PostgreSQL."""
    start_ts = time.perf_counter()
    cfg = config or load_config()
    effective_reports_dir = Path(reports_dir) if reports_dir else cfg.paths.reports_dir
    effective_batch_id = batch_id or discover_latest_batch_id(cfg.paths.processed_dir)
    effective_processed = (
        Path(processed_path)
        if processed_path is not None
        else (cfg.paths.processed_dir / f"sales_transformed_{effective_batch_id}.parquet")
    )

    logger = get_logger(
        "loading",
        log_level=cfg.log_level,
        log_file=cfg.paths.logs_dir / "pipeline.log",
        batch_id=effective_batch_id,
    )

    # 1. Enforce Phase 3 DQ Gate before touching warehouse tables.
    dq_report, dq_report_path = verify_dq_gate(effective_batch_id, effective_reports_dir)
    if not effective_processed.exists():
        raise FileNotFoundError(f"Processed Parquet dataset not found: {effective_processed}")

    parquet_num_rows = _count_parquet_rows(effective_processed)
    expected_accepted = int(dq_report["accepted_rows"])
    if parquet_num_rows != expected_accepted:
        raise WarehouseLoadError(
            f"Processed Parquet row count ({parquet_num_rows}) does not match "
            f"DQ report accepted_rows ({expected_accepted})."
        )

    db_manager = WarehouseConnectionManager(
        db_config=db_config or cfg.warehouse_db,
        log_level=cfg.log_level,
    )
    logger.info(
        "Starting idempotent warehouse load into %s from %s (%d rows)",
        db_manager.masked_dsn,
        effective_processed.name,
        parquet_num_rows,
    )

    if ensure_schema:
        db_manager.apply_schema()

    try:
        with db_manager.transaction() as (_, cur):
            # Clean any leftover staging rows for this batch_id inside the transaction.
            cur.execute(
                "DELETE FROM staging_sales_transactions WHERE batch_id = %s",
                (effective_batch_id,),
            )

            staged_count = _copy_parquet_to_staging(
                cur,
                effective_processed,
                batch_id_override=effective_batch_id,
            )

            (
                customers_upserted,
                products_upserted,
                inserted_count,
                updated_count,
            ) = _upsert_warehouse_from_staging(cur, effective_batch_id)

            unchanged_count = max(staged_count - inserted_count - updated_count, 0)

            # Clear staging rows for this batch after successful atomic upsert.
            cur.execute(
                "DELETE FROM staging_sales_transactions WHERE batch_id = %s",
                (effective_batch_id,),
            )

            duration_sec = time.perf_counter() - start_ts
            run_number = _insert_audit_record(
                cur,
                batch_id=effective_batch_id,
                status="SUCCESS",
                dq_status=str(dq_report["dq_status"]),
                total_source_rows=int(dq_report["total_source_rows"]),
                processed_records_count=staged_count,
                inserted_records_count=inserted_count,
                updated_records_count=updated_count,
                unchanged_records_count=unchanged_count,
                rejected_records_count=int(dq_report["quarantined_rows"]),
                valid_sales_count=int(dq_report["valid_sales_count"]),
                cancellations_count=int(dq_report["cancellations_count"]),
                unidentified_customers_count=int(dq_report["unidentified_customers_count"]),
                zero_unit_price_count=int(dq_report["zero_unit_price_count"]),
                exact_duplicates_count=int(dq_report["exact_duplicates_count"]),
                dq_report_path=str(dq_report_path.resolve()),
                duration_seconds=duration_sec,
            )

        result = LoadResult(
            batch_id=effective_batch_id,
            run_number=run_number,
            status="SUCCESS",
            dq_status=str(dq_report["dq_status"]),
            total_source_rows=int(dq_report["total_source_rows"]),
            processed_records_count=staged_count,
            inserted_records_count=inserted_count,
            updated_records_count=updated_count,
            unchanged_records_count=unchanged_count,
            rejected_records_count=int(dq_report["quarantined_rows"]),
            valid_sales_count=int(dq_report["valid_sales_count"]),
            cancellations_count=int(dq_report["cancellations_count"]),
            unidentified_customers_count=int(dq_report["unidentified_customers_count"]),
            zero_unit_price_count=int(dq_report["zero_unit_price_count"]),
            exact_duplicates_count=int(dq_report["exact_duplicates_count"]),
            customers_upserted_count=customers_upserted,
            products_upserted_count=products_upserted,
            duration_seconds=round(duration_sec, 3),
            dq_report_path=str(dq_report_path.resolve()),
            loaded_at=datetime.now(timezone.utc).isoformat(),
        )
        logger.info(
            "Load SUCCESS | run=%d | processed=%d | inserted=%d | updated=%d | unchanged=%d | "
            "rejected=%d | customers=%d | products=%d | duration=%.2fs",
            result.run_number,
            result.processed_records_count,
            result.inserted_records_count,
            result.updated_records_count,
            result.unchanged_records_count,
            result.rejected_records_count,
            result.customers_upserted_count,
            result.products_upserted_count,
            result.duration_seconds,
        )
        return result

    except Exception as exc:
        duration_sec = time.perf_counter() - start_ts
        logger.error(
            "Warehouse load rolled back for batch '%s': %s: %s",
            effective_batch_id,
            type(exc).__name__,
            str(exc),
        )
        # Best-effort audit failure entry in a separate transaction (never hides original error).
        try:
            with db_manager.transaction() as (_, cur):
                _insert_audit_record(
                    cur,
                    batch_id=effective_batch_id,
                    status="FAILED",
                    dq_status=str(dq_report["dq_status"]),
                    total_source_rows=int(dq_report["total_source_rows"]),
                    processed_records_count=parquet_num_rows,
                    inserted_records_count=0,
                    updated_records_count=0,
                    unchanged_records_count=0,
                    rejected_records_count=int(dq_report["quarantined_rows"]),
                    valid_sales_count=int(dq_report["valid_sales_count"]),
                    cancellations_count=int(dq_report["cancellations_count"]),
                    unidentified_customers_count=int(dq_report["unidentified_customers_count"]),
                    zero_unit_price_count=int(dq_report["zero_unit_price_count"]),
                    exact_duplicates_count=int(dq_report["exact_duplicates_count"]),
                    dq_report_path=str(dq_report_path.resolve()),
                    duration_seconds=duration_sec,
                    error_message=f"{type(exc).__name__}: {str(exc)}"[:500],
                )
        except Exception:
            pass
        raise


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Idempotently load validated Parquet batch into PostgreSQL.")
    parser.add_argument("--batch-id", default=None, help="Batch ID to load (defaults to latest).")
    parser.add_argument(
        "--ensure-schema",
        action="store_true",
        help="Apply sql/schema.sql before loading.",
    )
    args = parser.parse_args()

    res = load_batch_to_postgres(batch_id=args.batch_id, ensure_schema=args.ensure_schema)
    print(json.dumps(res.to_dict(), indent=2))
