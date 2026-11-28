"""Automated tests for Step 2: PySpark Transformation (src/transformation/transform.py)."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path

from pyspark.sql import Row

from src.extraction.extract import extract_raw_files
from src.transformation.transform import (
    EXTRACTED_CSV_SCHEMA,
    assign_transaction_ids,
    run_transformation,
    transform_dataframe,
)
from tests.conftest import write_sample_csv


def _make_raw_df(spark, rows: list[tuple[str, ...]]):
    """Build a raw DataFrame matching EXTRACTED_CSV_SCHEMA from compact test rows."""
    full_rows = []
    for idx, row in enumerate(rows, start=1):
        if len(row) == 8:
            full_rows.append((*row, "test_file.csv", str(idx), "test_batch"))
        else:
            full_rows.append(row)
    return spark.createDataFrame(full_rows, schema=EXTRACTED_CSV_SCHEMA)


def test_preserves_null_customer_cancellations_and_zero_price(spark) -> None:
    """Preserves valid NULL CustomerID, 'C' cancellations (negative qty/amount), and 0-price rows."""
    raw_df = _make_raw_df(
        spark,
        [
            # Normal sale
            ("536365", "85123A", "  WHITE   HEART ", "6", "2010-12-01 08:26:00", "2.55", "17850.0", "United Kingdom"),
            # Valid sale with missing CustomerID
            ("536414", "22139", "RETROSPOT TEA SET", "4", "2010-12-01 11:52:00", "3.50", "", "United Kingdom"),
            # Cancellation with 'C' prefix and negative quantity -> negative total_amount
            ("C536379", "D", "Discount", "-1", "2010-12-01 09:41:00", "27.50", "14527", "United Kingdom"),
            # Lowercase 'c' cancellation + zero unit price business exception
            ("c536380", "22140", "FREE SAMPLE", "-2", "12/01/2010 09:45", "0", "", "France"),
        ],
    )

    processed_df, quarantine_df = transform_dataframe(raw_df)
    assert quarantine_df.count() == 0

    results = {r["invoice_no"]: r for r in processed_df.collect()}
    assert len(results) == 4

    sale = results["536365"]
    assert sale["transaction_type"] == "SALE"
    assert sale["description"] == "WHITE HEART"
    assert sale["customer_id"] == "17850"
    assert sale["quantity"] == 6
    assert sale["total_amount"] == Decimal("15.3000")
    assert sale["is_unidentified_customer"] is False
    assert sale["is_zero_unit_price"] is False

    guest_sale = results["536414"]
    assert guest_sale["transaction_type"] == "SALE"
    assert guest_sale["customer_id"] is None
    assert guest_sale["is_unidentified_customer"] is True
    assert guest_sale["total_amount"] == Decimal("14.0000")

    cancel = results["C536379"]
    assert cancel["transaction_type"] == "CANCELLATION"
    assert cancel["quantity"] == -1
    assert cancel["total_amount"] == Decimal("-27.5000")

    zero_cancel = results["c536380"]
    assert zero_cancel["transaction_type"] == "CANCELLATION"
    assert zero_cancel["is_zero_unit_price"] is True
    assert zero_cancel["is_unidentified_customer"] is True
    assert zero_cancel["total_amount"] == Decimal("0.0000")


def test_exact_duplicates_quarantined_vs_legitimate_repeated_lines(spark) -> None:
    """Quarantines exact canonical duplicates while preserving legitimate repeated InvoiceNo+StockCode lines."""
    raw_df = _make_raw_df(
        spark,
        [
            # Row 1: Original line
            ("536365", "85123A", "WHITE HEART", "6", "2010-12-01 08:26:00", "2.55", "17850", "United Kingdom"),
            # Row 2: Exact duplicate differing only in extra whitespace -> quarantined as EXACT_DUPLICATE
            ("536365", "85123A", "WHITE   HEART ", "6", "2010-12-01 08:26:00", "2.55", "17850", "United Kingdom"),
            # Row 3: Legitimate second line on same InvoiceNo + StockCode with different quantity -> preserved!
            ("536365", "85123A", "WHITE HEART", "12", "2010-12-01 08:26:00", "2.55", "17850", "United Kingdom"),
        ],
    )

    processed_df, quarantine_df = transform_dataframe(raw_df)
    processed = sorted(processed_df.collect(), key=lambda r: r["quantity"])
    quarantined = quarantine_df.collect()

    assert len(processed) == 2
    assert [r["quantity"] for r in processed] == [6, 12]
    assert [r["line_sequence"] for r in processed] == [1, 2]
    assert processed[0]["transaction_id"] != processed[1]["transaction_id"]
    assert processed[0]["source_row_num"] == 1  # deterministic earliest representative kept

    assert len(quarantined) == 1
    assert quarantined[0]["rejection_reason"] == "EXACT_DUPLICATE"
    assert quarantined[0]["source_row_num"] == 2


def test_quarantine_reasons_for_all_malformed_cases(spark) -> None:
    """Assigns explicit rejection_reason for every invalid record rule."""
    raw_df = _make_raw_df(
        spark,
        [
            ("", "85123A", "ITEM", "1", "2010-12-01 08:26:00", "2.50", "17850", "UK"),
            ("536366", "", "ITEM", "1", "2010-12-01 08:26:00", "2.50", "17850", "UK"),
            ("536367", "85123A", "ITEM", "1", "not-a-date", "2.50", "17850", "UK"),
            ("536368", "85123A", "ITEM", "1", "2010-12-01 08:26:00", "abc", "17850", "UK"),
            ("A563186", "B", "Adjust bad debt", "1", "2011-08-12 14:51:00", "-11062.06", "", "UK"),
            ("536369", "85123A", "ITEM", "xyz", "2010-12-01 08:26:00", "2.50", "17850", "UK"),
            ("536370", "85123A", "ITEM", "0", "2010-12-01 08:26:00", "2.50", "17850", "UK"),
            ("536371", "85123A", "DAMAGED", "-5", "2010-12-01 08:26:00", "2.50", "", "UK"),
            ("C536372", "85123A", "BAD CANCEL", "5", "2010-12-01 08:26:00", "2.50", "17850", "UK"),
        ],
    )

    processed_df, quarantine_df = transform_dataframe(raw_df)
    assert processed_df.count() == 0

    reasons = {r["source_row_num"]: r["rejection_reason"] for r in quarantine_df.collect()}
    assert reasons == {
        1: "MISSING_INVOICE_NO",
        2: "MISSING_STOCK_CODE",
        3: "INVALID_TRANSACTION_DATE",
        4: "NON_NUMERIC_UNIT_PRICE",
        5: "NEGATIVE_UNIT_PRICE",
        6: "NON_NUMERIC_QUANTITY",
        7: "ZERO_QUANTITY",
        8: "INVALID_SALE_QUANTITY",
        9: "INVALID_CANCELLATION_QUANTITY",
    }


def test_transaction_id_deterministic_for_identical_ordering_attributes(spark) -> None:
    """Even when business ordering attributes tie, source_file + source_row_num keeps IDs deterministic."""
    ts = datetime(2010, 12, 1, 8, 26, 0)
    rows = [
        Row(
            invoice_no="536365",
            stock_code="85123A",
            transaction_date=ts,
            quantity=6,
            unit_price=Decimal("2.5500"),
            description="WHITE HEART",
            customer_id="17850",
            country="United Kingdom",
            source_file="online_retail_2010_12.csv",
            source_row_num=10,
        ),
        Row(
            invoice_no="536365",
            stock_code="85123A",
            transaction_date=ts,
            quantity=6,
            unit_price=Decimal("2.5500"),
            description="WHITE HEART",
            customer_id="17850",
            country="United Kingdom",
            source_file="online_retail_2010_12.csv",
            source_row_num=25,
        ),
        Row(
            invoice_no="536365",
            stock_code="85123A",
            transaction_date=ts,
            quantity=6,
            unit_price=Decimal("2.5500"),
            description="WHITE HEART",
            customer_id="17850",
            country="United Kingdom",
            source_file="online_retail_2011_01.csv",
            source_row_num=2,
        ),
    ]

    df1 = assign_transaction_ids(spark.createDataFrame(rows).coalesce(1))
    # Reverse order and repartition across 4 partitions to force shuffle.
    df2 = assign_transaction_ids(spark.createDataFrame(list(reversed(rows))).repartition(4))

    map1 = {(r["source_file"], r["source_row_num"]): (r["line_sequence"], r["transaction_id"]) for r in df1.collect()}
    map2 = {(r["source_file"], r["source_row_num"]): (r["line_sequence"], r["transaction_id"]) for r in df2.collect()}

    assert map1 == map2
    assert len({v[1] for v in map1.values()}) == 3
    assert map1[("online_retail_2010_12.csv", 10)][0] == 1
    assert map1[("online_retail_2010_12.csv", 25)][0] == 2
    assert map1[("online_retail_2011_01.csv", 2)][0] == 3


def test_transaction_id_uniqueness_and_shuffled_input_invariance(spark) -> None:
    """Distinct legitimate lines keep identical transaction_ids even if CSV input rows are shuffled."""
    base_rows = [
        ("536365", "85123A", "WHITE HEART", "6", "2010-12-01 08:26:00", "2.55", "17850", "United Kingdom"),
        ("536365", "85123A", "WHITE HEART", "12", "2010-12-01 08:26:00", "2.40", "17850", "United Kingdom"),
        ("536365", "71053", "WHITE LANTERN", "6", "2010-12-01 08:26:00", "3.39", "17850", "United Kingdom"),
        ("C536379", "D", "Discount", "-1", "2010-12-01 09:41:00", "27.50", "14527", "United Kingdom"),
    ]

    df_ordered, _ = transform_dataframe(_make_raw_df(spark, base_rows))
    df_shuffled, _ = transform_dataframe(_make_raw_df(spark, list(reversed(base_rows))).repartition(4))

    ordered_ids = {(r["invoice_no"], r["stock_code"], r["quantity"]): r["transaction_id"] for r in df_ordered.collect()}
    shuffled_ids = {(r["invoice_no"], r["stock_code"], r["quantity"]): r["transaction_id"] for r in df_shuffled.collect()}

    assert ordered_ids == shuffled_ids
    assert len(set(ordered_ids.values())) == len(base_rows)


def test_end_to_end_extract_transform_parquet_roundtrip(spark, tmp_path: Path) -> None:
    """Runs extract + transform + Parquet output on a multi-file fixture."""
    raw_dir = tmp_path / "raw"
    staging_dir = tmp_path / "staging"
    processed_dir = tmp_path / "processed"
    quarantine_dir = tmp_path / "quarantine"
    reports_dir = tmp_path / "reports"

    write_sample_csv(
        raw_dir / "online_retail_2010_12.csv",
        [
            ["536365", "85123A", "WHITE HEART", "6", "2010-12-01 08:26:00", "2.55", "17850", "United Kingdom"],
            ["536365", "85123A", "WHITE HEART", "6", "2010-12-01 08:26:00", "2.55", "17850", "United Kingdom"],  # exact dup
        ],
    )
    write_sample_csv(
        raw_dir / "online_retail_2011_01.csv",
        [
            ["C536379", "D", "Discount", "-1", "2011-01-04 09:41:00", "27.50", "", "France"],  # cancel + null customer
            ["539999", "22139", "FREE", "2", "2011-01-05 10:00:00", "0", "12345", "Germany"],  # zero price
            ["540000", "22140", "BAD", "-3", "2011-01-05 10:05:00", "1.50", "12345", "Germany"],  # invalid sale qty
        ],
    )

    manifest = extract_raw_files(
        raw_dir=raw_dir,
        staging_root=staging_dir,
        reports_dir=reports_dir,
        batch_id="e2e_test_batch",
    )
    metrics = run_transformation(
        staged_dir=Path(manifest.staged_dir),
        processed_dir=processed_dir,
        quarantine_dir=quarantine_dir,
        reports_dir=reports_dir,
        batch_id=manifest.batch_id,
        spark=spark,
    )

    assert metrics.total_source_rows == 5
    assert metrics.accepted_records_count == 3
    assert metrics.valid_sales_count == 2
    assert metrics.cancellations_count == 1
    assert metrics.quarantined_records_count == 2
    assert metrics.exact_duplicates_count == 1
    assert metrics.malformed_records_count == 1
    assert metrics.unidentified_customers_count == 1
    assert metrics.zero_unit_price_count == 1

    proc_df = spark.read.parquet(metrics.processed_path)
    quar_df = spark.read.parquet(metrics.quarantine_path)
    assert proc_df.count() == 3
    assert quar_df.count() == 2
