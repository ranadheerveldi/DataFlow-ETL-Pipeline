"""Automated tests for Step 3: Data Quality Validation & Reporting (src/validation/validate.py)."""

from __future__ import annotations

import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import Row
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.validation.validate import (
    DataQualityGateError,
    run_validation,
    validate_dataframes,
    write_quality_reports,
)

PROCESSED_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("invoice_no", StringType(), True),
        StructField("stock_code", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("transaction_type", StringType(), True),
        StructField("line_sequence", IntegerType(), True),
        StructField("description", StringType(), True),
        StructField("product_category", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DecimalType(12, 4), True),
        StructField("total_amount", DecimalType(14, 4), True),
        StructField("transaction_date", TimestampType(), True),
        StructField("country", StringType(), True),
        StructField("region", StringType(), True),
        StructField("is_unidentified_customer", BooleanType(), True),
        StructField("is_zero_unit_price", BooleanType(), True),
        StructField("source_file", StringType(), True),
        StructField("source_row_num", IntegerType(), True),
        StructField("batch_id", StringType(), True),
        StructField("transformed_at", TimestampType(), True),
    ]
)

QUARANTINE_SCHEMA = StructType(
    [
        StructField("invoice_no_raw", StringType(), True),
        StructField("stock_code_raw", StringType(), True),
        StructField("description_raw", StringType(), True),
        StructField("quantity_raw", StringType(), True),
        StructField("invoice_date_raw", StringType(), True),
        StructField("unit_price_raw", StringType(), True),
        StructField("customer_id_raw", StringType(), True),
        StructField("country_raw", StringType(), True),
        StructField("transaction_type", StringType(), True),
        StructField("rejection_reason", StringType(), True),
        StructField("source_file", StringType(), True),
        StructField("source_row_num", IntegerType(), True),
        StructField("batch_id", StringType(), True),
        StructField("quarantined_at", TimestampType(), True),
    ]
)


def _proc_row(**overrides) -> Row:
    base = {
        "transaction_id": "tx_001",
        "invoice_no": "536365",
        "stock_code": "85123A",
        "customer_id": "17850",
        "transaction_type": "SALE",
        "line_sequence": 1,
        "description": "WHITE HEART",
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
        "batch_id": "batch_val_01",
        "transformed_at": datetime(2026, 11, 26, 10, 0, 0),
    }
    base.update(overrides)
    return Row(**base)


def _quar_row(**overrides) -> Row:
    base = {
        "invoice_no_raw": "536365",
        "stock_code_raw": "85123A",
        "description_raw": "WHITE HEART",
        "quantity_raw": "6",
        "invoice_date_raw": "2010-12-01 08:26:00",
        "unit_price_raw": "2.55",
        "customer_id_raw": "17850",
        "country_raw": "United Kingdom",
        "transaction_type": "SALE",
        "rejection_reason": "EXACT_DUPLICATE",
        "source_file": "online_retail_2010_12.csv",
        "source_row_num": 2,
        "batch_id": "batch_val_01",
        "quarantined_at": datetime(2026, 11, 26, 10, 0, 0),
    }
    base.update(overrides)
    return Row(**base)


def _rule_status(report, rule_id: str) -> str:
    return next(r.status for r in report.validation_rules if r.rule_id == rule_id)


def test_valid_dataset_with_business_exceptions_passes(spark) -> None:
    """Valid dataset with NULL CustomerID, cancellations, and zero-price rows passes DQ gate."""
    proc_df = spark.createDataFrame(
        [
            _proc_row(transaction_id="tx_sale", source_row_num=1),
            # Business exception 1: NULL CustomerID
            _proc_row(
                transaction_id="tx_guest",
                invoice_no="536414",
                customer_id=None,
                is_unidentified_customer=True,
                source_row_num=2,
            ),
            # Business exception 2: CANCELLATION with negative qty & negative total_amount
            _proc_row(
                transaction_id="tx_cancel",
                invoice_no="C536379",
                transaction_type="CANCELLATION",
                quantity=-2,
                unit_price=Decimal("10.0000"),
                total_amount=Decimal("-20.0000"),
                source_row_num=3,
            ),
            # Business exception 3: Zero unit price
            _proc_row(
                transaction_id="tx_zero",
                invoice_no="536415",
                quantity=3,
                unit_price=Decimal("0.0000"),
                total_amount=Decimal("0.0000"),
                is_zero_unit_price=True,
                source_row_num=4,
            ),
        ],
        schema=PROCESSED_SCHEMA,
    )
    quar_df = spark.createDataFrame([_quar_row(source_row_num=5)], schema=QUARANTINE_SCHEMA)

    report = validate_dataframes(
        proc_df,
        quar_df,
        batch_id="batch_val_01",
        expected_source_rows=5,
    )

    assert report.dq_status == "PASSED"
    assert report.failed_checks_count == 0
    assert report.accepted_rows == 4
    assert report.quarantined_rows == 1
    assert report.valid_sales_count == 3
    assert report.cancellations_count == 1
    assert report.unidentified_customers_count == 1
    assert report.zero_unit_price_count == 1
    assert report.exact_duplicates_count == 1
    assert report.total_source_rows == 5


def test_duplicate_transaction_ids_fail_validation(spark) -> None:
    """Duplicate transaction_id values fail TX_ID_UNIQUE."""
    proc_df = spark.createDataFrame(
        [
            _proc_row(transaction_id="dup_id", source_row_num=1),
            _proc_row(transaction_id="dup_id", invoice_no="536366", source_row_num=2),
        ],
        schema=PROCESSED_SCHEMA,
    )
    quar_df = spark.createDataFrame([], schema=QUARANTINE_SCHEMA)

    report = validate_dataframes(proc_df, quar_df, batch_id="batch_dup")
    assert report.dq_status == "FAILED"
    assert _rule_status(report, "TX_ID_UNIQUE") == "FAILED"


def test_null_transaction_id_fails_validation(spark) -> None:
    """Null transaction_id values fail TX_ID_NOT_NULL."""
    proc_df = spark.createDataFrame([_proc_row(transaction_id=None)], schema=PROCESSED_SCHEMA)
    quar_df = spark.createDataFrame([], schema=QUARANTINE_SCHEMA)

    report = validate_dataframes(proc_df, quar_df, batch_id="batch_null_tx")
    assert report.dq_status == "FAILED"
    assert _rule_status(report, "TX_ID_NOT_NULL") == "FAILED"


def test_incorrect_transaction_classifications_fail_validation(spark) -> None:
    """Catches unsupported transaction_type, SALE with qty<=0, and CANCELLATION with qty>=0."""
    proc_df = spark.createDataFrame(
        [
            _proc_row(transaction_id="tx_1", transaction_type="REFUND", source_row_num=1),
            _proc_row(
                transaction_id="tx_2",
                transaction_type="SALE",
                quantity=-1,
                total_amount=Decimal("-2.5500"),
                source_row_num=2,
            ),
            _proc_row(
                transaction_id="tx_3",
                invoice_no="C536379",
                transaction_type="CANCELLATION",
                quantity=2,
                total_amount=Decimal("5.1000"),
                source_row_num=3,
            ),
        ],
        schema=PROCESSED_SCHEMA,
    )
    quar_df = spark.createDataFrame([], schema=QUARANTINE_SCHEMA)

    report = validate_dataframes(proc_df, quar_df, batch_id="batch_cls")
    assert report.dq_status == "FAILED"
    assert _rule_status(report, "TRANSACTION_TYPE_SUPPORTED") == "FAILED"
    assert _rule_status(report, "SALE_QUANTITY_POSITIVE") == "FAILED"
    assert _rule_status(report, "CANCELLATION_QUANTITY_NEGATIVE") == "FAILED"


def test_negative_unit_price_fails_validation(spark) -> None:
    """Negative unit_price fails UNIT_PRICE_NON_NEGATIVE."""
    proc_df = spark.createDataFrame(
        [
            _proc_row(
                transaction_id="tx_neg_price",
                quantity=1,
                unit_price=Decimal("-5.0000"),
                total_amount=Decimal("-5.0000"),
            )
        ],
        schema=PROCESSED_SCHEMA,
    )
    quar_df = spark.createDataFrame([], schema=QUARANTINE_SCHEMA)

    report = validate_dataframes(proc_df, quar_df, batch_id="batch_neg_price")
    assert report.dq_status == "FAILED"
    assert _rule_status(report, "UNIT_PRICE_NON_NEGATIVE") == "FAILED"


def test_invalid_transaction_date_fails_validation(spark) -> None:
    """Null or out-of-range transaction_date fails TRANSACTION_DATE_VALID."""
    proc_df = spark.createDataFrame(
        [
            _proc_row(transaction_id="tx_null_dt", transaction_date=None, source_row_num=1),
            _proc_row(
                transaction_id="tx_old_dt",
                transaction_date=datetime(1975, 1, 1, 0, 0, 0),
                source_row_num=2,
            ),
        ],
        schema=PROCESSED_SCHEMA,
    )
    quar_df = spark.createDataFrame([], schema=QUARANTINE_SCHEMA)

    report = validate_dataframes(proc_df, quar_df, batch_id="batch_bad_date")
    assert report.dq_status == "FAILED"
    assert _rule_status(report, "TRANSACTION_DATE_VALID") == "FAILED"


def test_incorrect_total_amount_fails_validation(spark) -> None:
    """Arithmetic mismatch between total_amount and quantity * unit_price fails TOTAL_AMOUNT_MATCH."""
    proc_df = spark.createDataFrame(
        [
            _proc_row(
                transaction_id="tx_bad_math",
                quantity=6,
                unit_price=Decimal("2.5500"),
                total_amount=Decimal("99.9900"),
            )
        ],
        schema=PROCESSED_SCHEMA,
    )
    quar_df = spark.createDataFrame([], schema=QUARANTINE_SCHEMA)

    report = validate_dataframes(proc_df, quar_df, batch_id="batch_math")
    assert report.dq_status == "FAILED"
    assert _rule_status(report, "TOTAL_AMOUNT_MATCH") == "FAILED"


def test_missing_quarantine_rejection_reason_fails_validation(spark) -> None:
    """Quarantined records lacking rejection_reason fail QUARANTINE_REASON_PRESENT."""
    proc_df = spark.createDataFrame([_proc_row()], schema=PROCESSED_SCHEMA)
    quar_df = spark.createDataFrame([_quar_row(rejection_reason=None)], schema=QUARANTINE_SCHEMA)

    report = validate_dataframes(proc_df, quar_df, batch_id="batch_q_reason")
    assert report.dq_status == "FAILED"
    assert _rule_status(report, "QUARANTINE_REASON_PRESENT") == "FAILED"


def test_row_conservation_mismatch_fails_validation(spark) -> None:
    """ROW_COUNT_RECONCILIATION fails when accepted + quarantined != expected_source_rows."""
    proc_df = spark.createDataFrame([_proc_row()], schema=PROCESSED_SCHEMA)
    quar_df = spark.createDataFrame([_quar_row()], schema=QUARANTINE_SCHEMA)

    report = validate_dataframes(
        proc_df,
        quar_df,
        batch_id="batch_reconcile",
        expected_source_rows=10,
    )
    assert report.dq_status == "FAILED"
    assert _rule_status(report, "ROW_COUNT_RECONCILIATION") == "FAILED"


def test_dq_gate_raises_and_writes_json_md_reports(spark, tmp_path: Path) -> None:
    """run_validation writes JSON/MD reports and raises DataQualityGateError when gate fails."""
    proc_path = tmp_path / "processed" / "sales_transformed_b1.parquet"
    quar_path = tmp_path / "quarantine" / "sales_quarantine_b1.parquet"
    reports_dir = tmp_path / "reports"
    manifest_path = reports_dir / "extraction_manifest_b1.json"

    reports_dir.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps({"batch_id": "b1", "total_rows": 2}), encoding="utf-8")

    spark.createDataFrame(
        [_proc_row(transaction_id="tx_ok", batch_id="b1")], schema=PROCESSED_SCHEMA
    ).write.mode("overwrite").parquet(str(proc_path))
    spark.createDataFrame(
        [_quar_row(batch_id="b1")], schema=QUARANTINE_SCHEMA
    ).write.mode("overwrite").parquet(str(quar_path))

    passed_report = run_validation(
        batch_id="b1",
        processed_path=proc_path,
        quarantine_path=quar_path,
        manifest_path=manifest_path,
        reports_dir=reports_dir,
        raise_on_failure=True,
        spark=spark,
    )
    assert passed_report.dq_status == "PASSED"
    assert (reports_dir / "data_quality_report_b1.json").exists()
    assert (reports_dir / "data_quality_report_b1.md").exists()

    # Now inject a gate failure (negative unit_price) and verify DataQualityGateError fires.
    proc_fail_path = tmp_path / "processed" / "sales_transformed_b2.parquet"
    quar_fail_path = tmp_path / "quarantine" / "sales_quarantine_b2.parquet"
    spark.createDataFrame(
        [
            _proc_row(
                transaction_id="tx_bad",
                unit_price=Decimal("-1.0000"),
                total_amount=Decimal("-6.0000"),
                batch_id="b2",
            )
        ],
        schema=PROCESSED_SCHEMA,
    ).write.mode("overwrite").parquet(str(proc_fail_path))
    spark.createDataFrame([], schema=QUARANTINE_SCHEMA).write.mode("overwrite").parquet(
        str(quar_fail_path)
    )

    with pytest.raises(DataQualityGateError, match="UNIT_PRICE_NON_NEGATIVE"):
        run_validation(
            batch_id="b2",
            processed_path=proc_fail_path,
            quarantine_path=quar_fail_path,
            reports_dir=reports_dir,
            raise_on_failure=True,
            spark=spark,
        )

    # Confirm failure reports were still persisted for auditability.
    fail_json = json.loads((reports_dir / "data_quality_report_b2.json").read_text(encoding="utf-8"))
    assert fail_json["dq_status"] == "FAILED"
    assert "UNIT_PRICE_NON_NEGATIVE" in fail_json["failure_reasons"][0]

    # Verify write_quality_reports directly returns both paths.
    j_path, m_path = write_quality_reports(passed_report, reports_dir)
    assert j_path.exists() and m_path.exists()
