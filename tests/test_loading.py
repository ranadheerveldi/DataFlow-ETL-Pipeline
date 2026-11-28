"""Automated tests for Step 4: PostgreSQL Schema & Idempotent Loading."""

from __future__ import annotations

import json
import os
import uuid
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from config.config import WarehouseDBConfig, load_config
from src.database.db_connection import DatabaseConnectionError, WarehouseConnectionManager
from src.loading.load import (
    DataQualityRejectedError,
    load_batch_to_postgres,
    verify_dq_gate,
)

PARQUET_ARROW_SCHEMA = pa.schema(
    [
        ("transaction_id", pa.string()),
        ("invoice_no", pa.string()),
        ("stock_code", pa.string()),
        ("customer_id", pa.string()),
        ("transaction_type", pa.string()),
        ("line_sequence", pa.int32()),
        ("description", pa.string()),
        ("product_category", pa.string()),
        ("quantity", pa.int32()),
        ("unit_price", pa.decimal128(12, 4)),
        ("total_amount", pa.decimal128(14, 4)),
        ("transaction_date", pa.timestamp("us")),
        ("country", pa.string()),
        ("region", pa.string()),
        ("is_unidentified_customer", pa.bool_()),
        ("is_zero_unit_price", pa.bool_()),
        ("source_file", pa.string()),
        ("source_row_num", pa.int32()),
        ("batch_id", pa.string()),
        ("transformed_at", pa.timestamp("us")),
    ]
)


def _write_test_parquet_and_dq(
    base_dir: Path,
    batch_id: str,
    rows: list[dict],
    dq_status: str = "PASSED",
    quarantined_rows: int = 1,
    exact_duplicates_count: int = 1,
) -> tuple[Path, Path]:
    """Write a compact valid Parquet dataset and matching DQ report JSON."""
    proc_dir = base_dir / "processed"
    reports_dir = base_dir / "reports"
    proc_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)

    parquet_path = proc_dir / f"sales_transformed_{batch_id}.parquet"
    table = pa.Table.from_pylist(rows, schema=PARQUET_ARROW_SCHEMA)
    pq.write_table(table, parquet_path)

    valid_sales = sum(1 for r in rows if r["transaction_type"] == "SALE")
    cancellations = sum(1 for r in rows if r["transaction_type"] == "CANCELLATION")
    unidentified = sum(1 for r in rows if r["customer_id"] is None)
    zero_price = sum(1 for r in rows if r["unit_price"] == Decimal("0.0000"))

    dq_payload = {
        "batch_id": batch_id,
        "dq_status": dq_status,
        "failed_checks_count": 0 if dq_status == "PASSED" else 1,
        "failure_reasons": [] if dq_status == "PASSED" else ["UNIT_PRICE_NON_NEGATIVE: failed"],
        "total_source_rows": len(rows) + quarantined_rows,
        "accepted_rows": len(rows),
        "quarantined_rows": quarantined_rows,
        "valid_sales_count": valid_sales,
        "cancellations_count": cancellations,
        "unidentified_customers_count": unidentified,
        "zero_unit_price_count": zero_price,
        "exact_duplicates_count": exact_duplicates_count,
    }
    dq_path = reports_dir / f"data_quality_report_{batch_id}.json"
    dq_path.write_text(json.dumps(dq_payload), encoding="utf-8")
    return parquet_path, reports_dir


def _sample_rows(batch_id: str = "test_load_batch_01") -> list[dict]:
    now = datetime(2026, 11, 26, 12, 0, 0)
    return [
        {
            "transaction_id": "tx_sale_001",
            "invoice_no": "536365",
            "stock_code": "85123A",
            "customer_id": "17850",
            "transaction_type": "SALE",
            "line_sequence": 1,
            "description": "WHITE HANGING HEART",
            "product_category": "Home Decor",
            "quantity": 6,
            "unit_price": Decimal("2.5500"),
            "total_amount": Decimal("15.3000"),
            "transaction_date": datetime(2010, 12, 1, 8, 26, 0),
            "country": "United Kingdom",
            "region": "United Kingdom",
            "is_unidentified_customer": False,
            "is_zero_unit_price": False,
            "source_file": "online_retail_2010_12.csv",
            "source_row_num": 1,
            "batch_id": batch_id,
            "transformed_at": now,
        },
        {
            "transaction_id": "tx_guest_002",
            "invoice_no": "536414",
            "stock_code": "22139",
            "customer_id": None,
            "transaction_type": "SALE",
            "line_sequence": 1,
            "description": None,
            "product_category": "General Merchandise",
            "quantity": 4,
            "unit_price": Decimal("0.0000"),
            "total_amount": Decimal("0.0000"),
            "transaction_date": datetime(2010, 12, 1, 11, 52, 0),
            "country": "United Kingdom",
            "region": "United Kingdom",
            "is_unidentified_customer": True,
            "is_zero_unit_price": True,
            "source_file": "online_retail_2010_12.csv",
            "source_row_num": 2,
            "batch_id": batch_id,
            "transformed_at": now,
        },
        {
            "transaction_id": "tx_cancel_003",
            "invoice_no": "C536379",
            "stock_code": "D",
            "customer_id": "14527",
            "transaction_type": "CANCELLATION",
            "line_sequence": 1,
            "description": "Discount",
            "product_category": "Fees & Adjustments",
            "quantity": -1,
            "unit_price": Decimal("27.5000"),
            "total_amount": Decimal("-27.5000"),
            "transaction_date": datetime(2010, 12, 1, 9, 41, 0),
            "country": "France",
            "region": "Western Europe",
            "is_unidentified_customer": False,
            "is_zero_unit_price": False,
            "source_file": "online_retail_2010_12.csv",
            "source_row_num": 3,
            "batch_id": batch_id,
            "transformed_at": now,
        },
    ]


@pytest.fixture()
def isolated_pg_config() -> WarehouseDBConfig:
    """Create an isolated ephemeral PostgreSQL schema so tests never mutate warehouse data."""
    cfg = load_config()
    db_cfg = WarehouseDBConfig(
        host=os.getenv("TEST_WAREHOUSE_DB_HOST", cfg.warehouse_db.host),
        port=int(os.getenv("TEST_WAREHOUSE_DB_PORT", str(cfg.warehouse_db.port))),
        database=os.getenv("TEST_WAREHOUSE_DB_NAME", cfg.warehouse_db.database),
        user=os.getenv("TEST_WAREHOUSE_DB_USER", cfg.warehouse_db.user),
        password=os.getenv("TEST_WAREHOUSE_DB_PASSWORD", cfg.warehouse_db.password),
        schema=f"test_iso_{uuid.uuid4().hex[:10]}",
    )

    mgr = WarehouseConnectionManager(db_config=db_cfg)
    try:
        info = mgr.check_connection()
    except DatabaseConnectionError as exc:
        pytest.fail(
            f"PostgreSQL integration test database unreachable ({mgr.masked_dsn}). "
            f"Configure .env or TEST_WAREHOUSE_DB_* credentials before running Phase 4 tests. Error: {exc}"
        )

    assert info["database"] == db_cfg.database

    # Create isolated schema and set user search_path ONLY inside the test schema.
    with mgr.transaction() as (_, cur):
        cur.execute(f"CREATE SCHEMA {db_cfg.schema}")

    class _SchemaScopedManager(WarehouseConnectionManager):
        def connect(self):
            conn = super().connect()
            with conn.cursor() as c:
                c.execute(f"SET search_path TO {db_cfg.schema}")
            conn.commit()
            return conn

    try:
        # Store helper on db_cfg via monkey-friendly wrapper object returned below.
        yield db_cfg, _SchemaScopedManager(db_cfg)
    finally:
        with mgr.transaction() as (_, cur):
            cur.execute(f"DROP SCHEMA IF EXISTS {db_cfg.schema} CASCADE")


def test_connection_error_masks_credentials() -> None:
    """Connection failures must raise DatabaseConnectionError and never expose passwords."""
    secret = "super_secret_pw_999"
    bad_cfg = WarehouseDBConfig(
        host="127.0.0.1",
        port=59999,
        database="nonexistent_db",
        user="dataflow_user",
        password=secret,
    )
    mgr = WarehouseConnectionManager(db_config=bad_cfg)
    assert secret not in mgr.masked_dsn

    with pytest.raises(DatabaseConnectionError) as exc_info:
        mgr.check_connection()
    assert secret not in str(exc_info.value)


def test_dq_gate_refuses_missing_or_failed_report(tmp_path: Path) -> None:
    """Loader refuses to load when DQ report is missing or FAILED."""
    batch_id = "dq_gate_test"
    parquet_path, reports_dir = _write_test_parquet_and_dq(
        tmp_path,
        batch_id,
        _sample_rows(batch_id),
        dq_status="FAILED",
    )

    with pytest.raises(DataQualityRejectedError, match="DQ status is 'FAILED'"):
        verify_dq_gate(batch_id, reports_dir)

    with pytest.raises(DataQualityRejectedError, match="DQ status is 'FAILED'"):
        load_batch_to_postgres(
            batch_id=batch_id,
            processed_path=parquet_path,
            reports_dir=reports_dir,
        )

    (reports_dir / f"data_quality_report_{batch_id}.json").unlink()
    with pytest.raises(DataQualityRejectedError, match="report missing"):
        verify_dq_gate(batch_id, reports_dir)


def test_schema_creation_and_fk_constraints(isolated_pg_config) -> None:
    """Applies schema.sql in isolated schema and verifies FK and CHECK constraints."""
    db_cfg, schema_mgr = isolated_pg_config
    schema_mgr.apply_schema()

    counts = schema_mgr.get_table_counts()
    assert counts == {
        "customers": 0,
        "products": 0,
        "sales_transactions": 0,
        "staging_sales_transactions": 0,
        "pipeline_audit": 0,
    }

    # Foreign key check: inserting transaction referencing missing product must fail.
    with pytest.raises(psycopg2.IntegrityError):
        with schema_mgr.transaction() as (_, cur):
            cur.execute(
                """
                INSERT INTO sales_transactions (
                    transaction_id, invoice_no, stock_code, customer_id,
                    transaction_type, line_sequence, description, quantity,
                    unit_price, total_amount, transaction_date, country, region,
                    is_unidentified_customer, is_zero_unit_price, source_file,
                    source_row_num, batch_id, transformed_at
                ) VALUES (
                    'tx_bad_fk', '536365', 'MISSING_SKU', NULL,
                    'SALE', 1, 'TEST', 1, 1.0000, 1.0000,
                    NOW(), 'United Kingdom', 'United Kingdom', TRUE, FALSE,
                    'f.csv', 1, 'b1', NOW()
                )
                """
            )


def test_load_dimensions_facts_business_exceptions_and_idempotency(
    isolated_pg_config,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tests full load, NULL customer_id, cancellations, zero-price, audit, and idempotent reruns."""
    db_cfg, schema_mgr = isolated_pg_config
    schema_mgr.apply_schema()

    # Route WarehouseConnectionManager inside load.py to use our isolated schema search_path.
    monkeypatch.setattr(
        "src.loading.load.WarehouseConnectionManager",
        lambda db_config=None, log_level="INFO": schema_mgr,
    )

    batch_id = "iso_batch_01"
    rows = _sample_rows(batch_id)
    parquet_path, reports_dir = _write_test_parquet_and_dq(
        tmp_path,
        batch_id,
        rows,
        dq_status="PASSED",
        quarantined_rows=2,
        exact_duplicates_count=1,
    )

    # First execution: all 3 fact rows inserted.
    res1 = load_batch_to_postgres(
        batch_id=batch_id,
        processed_path=parquet_path,
        reports_dir=reports_dir,
        db_config=db_cfg,
    )
    assert res1.status == "SUCCESS"
    assert res1.run_number == 1
    assert res1.processed_records_count == 3
    assert res1.inserted_records_count == 3
    assert res1.updated_records_count == 0
    assert res1.unchanged_records_count == 0
    assert res1.rejected_records_count == 2
    assert res1.customers_upserted_count == 2  # only non-null customers (17850, 14527)
    assert res1.products_upserted_count == 3

    counts1 = schema_mgr.get_table_counts()
    assert counts1["customers"] == 2
    assert counts1["products"] == 3
    assert counts1["sales_transactions"] == 3
    assert counts1["staging_sales_transactions"] == 0
    assert counts1["pipeline_audit"] == 1

    # Second execution (idempotent rerun of same batch): 0 inserted, 0 updated, 3 unchanged.
    res2 = load_batch_to_postgres(
        batch_id=batch_id,
        processed_path=parquet_path,
        reports_dir=reports_dir,
        db_config=db_cfg,
    )
    assert res2.status == "SUCCESS"
    assert res2.run_number == 2
    assert res2.inserted_records_count == 0
    assert res2.updated_records_count == 0
    assert res2.unchanged_records_count == 3

    counts2 = schema_mgr.get_table_counts()
    assert counts2["customers"] == 2
    assert counts2["products"] == 3
    assert counts2["sales_transactions"] == 3
    assert counts2["pipeline_audit"] == 2

    # Third execution with 1 genuinely modified row: 0 inserted, 1 updated, 2 unchanged.
    modified_rows = _sample_rows(batch_id)
    modified_rows[0]["unit_price"] = Decimal("3.0000")
    modified_rows[0]["total_amount"] = Decimal("18.0000")
    mod_parquet_path, mod_reports_dir = _write_test_parquet_and_dq(
        tmp_path / "mod",
        batch_id,
        modified_rows,
        dq_status="PASSED",
        quarantined_rows=2,
        exact_duplicates_count=1,
    )
    res3 = load_batch_to_postgres(
        batch_id=batch_id,
        processed_path=mod_parquet_path,
        reports_dir=mod_reports_dir,
        db_config=db_cfg,
    )
    assert res3.status == "SUCCESS"
    assert res3.run_number == 3
    assert res3.inserted_records_count == 0
    assert res3.updated_records_count == 1
    assert res3.unchanged_records_count == 2

    # Verify NULL customer_id, cancellation, and zero-price persistence in PostgreSQL.
    with schema_mgr.transaction() as (_, cur):
        cur.execute(
            """
            SELECT transaction_id, customer_id, transaction_type, quantity,
                   unit_price, total_amount, is_unidentified_customer, is_zero_unit_price
            FROM sales_transactions
            ORDER BY transaction_id
            """
        )
        db_rows = {r[0]: r for r in cur.fetchall()}

    assert db_rows["tx_guest_002"][1] is None
    assert db_rows["tx_guest_002"][6] is True
    assert db_rows["tx_guest_002"][7] is True
    assert db_rows["tx_guest_002"][5] == Decimal("0.0000")

    assert db_rows["tx_cancel_003"][2] == "CANCELLATION"
    assert db_rows["tx_cancel_003"][3] == -1
    assert db_rows["tx_cancel_003"][5] == Decimal("-27.5000")


def test_duplicate_transaction_rejected_by_pk_and_transaction_rollback(
    isolated_pg_config,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Constraint violation mid-load rolls back staging, dimensions, and facts atomically."""
    db_cfg, schema_mgr = isolated_pg_config
    schema_mgr.apply_schema()

    monkeypatch.setattr(
        "src.loading.load.WarehouseConnectionManager",
        lambda db_config=None, log_level="INFO": schema_mgr,
    )

    # 1. Direct duplicate PK insert must raise IntegrityError.
    batch_ok = "batch_pk_ok"
    ok_path, ok_reports = _write_test_parquet_and_dq(tmp_path / "ok", batch_ok, _sample_rows(batch_ok))
    load_batch_to_postgres(batch_id=batch_ok, processed_path=ok_path, reports_dir=ok_reports, db_config=db_cfg)

    with pytest.raises(psycopg2.IntegrityError):
        with schema_mgr.transaction() as (_, cur):
            cur.execute(
                """
                INSERT INTO sales_transactions (
                    transaction_id, invoice_no, stock_code, customer_id,
                    transaction_type, line_sequence, description, quantity,
                    unit_price, total_amount, transaction_date, country, region,
                    is_unidentified_customer, is_zero_unit_price, source_file,
                    source_row_num, batch_id, transformed_at
                )
                SELECT
                    transaction_id, 'DUP999', stock_code, customer_id,
                    transaction_type, 99, description, quantity,
                    unit_price, total_amount, transaction_date, country, region,
                    is_unidentified_customer, is_zero_unit_price, source_file,
                    source_row_num, batch_id, transformed_at
                FROM sales_transactions WHERE transaction_id = 'tx_sale_001'
                """
            )

    # 2. Mid-load constraint failure in a new batch must roll back completely (zero partial inserts).
    bad_batch = "batch_rollback_01"
    bad_rows = _sample_rows(bad_batch)
    # Use fresh transaction_ids and inject invalid SALE negative quantity on row 2.
    bad_rows[0]["transaction_id"] = "rb_tx_1"
    bad_rows[0]["invoice_no"] = "900001"
    bad_rows[0]["customer_id"] = "99901"
    bad_rows[0]["stock_code"] = "RB_SKU_1"

    bad_rows[1]["transaction_id"] = "rb_tx_2"
    bad_rows[1]["invoice_no"] = "900002"
    bad_rows[1]["stock_code"] = "RB_SKU_2"
    bad_rows[1]["transaction_type"] = "SALE"
    bad_rows[1]["quantity"] = -5  # violates chk_sales_tx_quantity_by_type!
    bad_rows[1]["total_amount"] = Decimal("0.0000")

    bad_rows[2]["transaction_id"] = "rb_tx_3"
    bad_rows[2]["invoice_no"] = "C900003"
    bad_rows[2]["stock_code"] = "RB_SKU_3"

    bad_path, bad_reports = _write_test_parquet_and_dq(tmp_path / "rb", bad_batch, bad_rows)

    with pytest.raises(psycopg2.IntegrityError):
        load_batch_to_postgres(
            batch_id=bad_batch,
            processed_path=bad_path,
            reports_dir=bad_reports,
            db_config=db_cfg,
        )

    # Verify zero partial commits from bad_batch!
    with schema_mgr.transaction() as (_, cur):
        cur.execute("SELECT COUNT(*) FROM sales_transactions WHERE batch_id = %s", (bad_batch,))
        assert cur.fetchone()[0] == 0
        cur.execute("SELECT COUNT(*) FROM customers WHERE customer_id = '99901'")
        assert cur.fetchone()[0] == 0
        cur.execute("SELECT COUNT(*) FROM products WHERE stock_code = 'RB_SKU_1'")
        assert cur.fetchone()[0] == 0
        cur.execute("SELECT COUNT(*) FROM staging_sales_transactions WHERE batch_id = %s", (bad_batch,))
        assert cur.fetchone()[0] == 0
        cur.execute("SELECT status FROM pipeline_audit WHERE batch_id = %s", (bad_batch,))
        audit_row = cur.fetchone()
        assert audit_row is not None and audit_row[0] == "FAILED"
