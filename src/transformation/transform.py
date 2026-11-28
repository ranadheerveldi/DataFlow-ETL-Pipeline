"""Step 2: PySpark DataFrame cleaning, normalization, deduplication, and quarantine routing.

Reads extracted CSV files from staging, preserves original source fields alongside
standardized analytical columns, classifies SALE vs CANCELLATION transactions,
preserves NULL CustomerID and zero-price business exceptions, isolates exact
duplicates and malformed rows into quarantine with explicit rejection reasons,
and computes deterministic, collision-free transaction_id keys.
"""

from __future__ import annotations

import json
import os
import sys
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType, StringType, StructField, StructType

from config.config import PipelineConfig, load_config
from src.utils.logger import get_logger

EXTRACTED_CSV_SCHEMA = StructType(
    [
        StructField("InvoiceNo", StringType(), True),
        StructField("StockCode", StringType(), True),
        StructField("Description", StringType(), True),
        StructField("Quantity", StringType(), True),
        StructField("InvoiceDate", StringType(), True),
        StructField("UnitPrice", StringType(), True),
        StructField("CustomerID", StringType(), True),
        StructField("Country", StringType(), True),
        StructField("source_file", StringType(), True),
        StructField("source_row_num", StringType(), True),
        StructField("batch_id", StringType(), True),
    ]
)

CANONICAL_DEDUP_COLUMNS: tuple[str, ...] = (
    "invoice_no",
    "stock_code",
    "description",
    "quantity",
    "transaction_date",
    "unit_price",
    "customer_id",
    "country",
)

SUPPORTED_DATE_FORMATS: tuple[str, ...] = (
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd HH:mm",
    "yyyy-MM-dd'T'HH:mm:ss",
    "MM/dd/yyyy HH:mm:ss",
    "MM/dd/yyyy HH:mm",
    "dd/MM/yyyy HH:mm:ss",
    "dd/MM/yyyy HH:mm",
    "dd-MM-yyyy HH:mm:ss",
    "dd-MM-yyyy HH:mm",
    "yyyy-MM-dd",
)

PROCESSED_COLUMNS: tuple[str, ...] = (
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
    "batch_id",
    "transformed_at",
)

QUARANTINE_COLUMNS: tuple[str, ...] = (
    "invoice_no_raw",
    "stock_code_raw",
    "description_raw",
    "quantity_raw",
    "invoice_date_raw",
    "unit_price_raw",
    "customer_id_raw",
    "country_raw",
    "transaction_type",
    "rejection_reason",
    "source_file",
    "source_row_num",
    "batch_id",
    "quarantined_at",
)


@dataclass(frozen=True)
class TransformationMetrics:
    """Detailed counts captured during PySpark transformation."""

    batch_id: str
    staged_dir: str
    processed_path: str
    quarantine_path: str
    total_source_rows: int
    accepted_records_count: int
    valid_sales_count: int
    cancellations_count: int
    quarantined_records_count: int
    malformed_records_count: int
    exact_duplicates_count: int
    unidentified_customers_count: int
    zero_unit_price_count: int
    quarantine_reason_breakdown: dict[str, int]
    transformed_at: str

    def to_dict(self) -> dict:
        """Convert metrics to JSON-serializable dictionary."""
        return asdict(self)


def create_spark_session(
    app_name: str = "DataFlow_Sales_ETL",
    master: str = "local[*]",
    driver_memory: str = "2g",
    shuffle_partitions: int = 8,
) -> SparkSession:
    """Create a configured embedded SparkSession bound to the active Python interpreter."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    spark = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def _null_if_blank(col_expr: F.Column) -> F.Column:
    """Trim string column and convert empty string to NULL."""
    trimmed = F.trim(col_expr)
    return F.when(trimmed.isNull() | (trimmed == F.lit("")), F.lit(None)).otherwise(trimmed)


def _derive_product_category(stock_code_col: F.Column, desc_col: F.Column) -> F.Column:
    """Map StockCode/Description keywords to clean retail product categories."""
    sc = F.upper(F.coalesce(stock_code_col, F.lit("")))
    desc = F.upper(F.coalesce(desc_col, F.lit("")))

    return (
        F.when(
            sc.isin("POST", "DOT", "M", "D", "BANK CHARGES", "CRUK", "AMAZONFEE", "S")
            | desc.rlike(r"\b(POSTAGE|DISCOUNT|MANUAL|FEE|CHARGES|COMMISSION)\b"),
            F.lit("Fees & Adjustments"),
        )
        .when(
            desc.rlike(r"\b(LIGHT|T-LIGHT|LANTERN|CANDLE|HOLDER|LAMP)\b"),
            F.lit("Lighting & Candles"),
        )
        .when(
            desc.rlike(r"\b(BAG|TOTE|PURSE|LUGGAGE|POUCH|BACKPACK)\b"),
            F.lit("Bags & Accessories"),
        )
        .when(
            desc.rlike(r"\b(MUG|CUP|TEAPOT|PLATE|BOWL|CAKE|JUG|KITCHEN|CUTLERY|SPOON)\b"),
            F.lit("Kitchen & Dining"),
        )
        .when(
            desc.rlike(r"\b(CHRISTMAS|XMAS|ADVENT|SANTA|REINDEER|EASTER|HALLOWEEN)\b"),
            F.lit("Seasonal & Holiday"),
        )
        .when(
            desc.rlike(r"\b(HEART|FRAME|CLOCK|MIRROR|SIGN|PLAQUE|DOORMAT|CUSHION|VASE)\b"),
            F.lit("Home Decor"),
        )
        .when(
            desc.rlike(r"\b(CARD|WRAP|GIFT|RIBBON|STICKER|NOTEBOOK|PEN|PENCIL|TAPE)\b"),
            F.lit("Stationery & Gifts"),
        )
        .when(
            desc.rlike(r"\b(TOY|GAME|DOLL|PUZZLE|TEDDY|PLAYHOUSE|SKIPPING)\b"),
            F.lit("Toys & Games"),
        )
        .otherwise(F.lit("General Merchandise"))
    )


def _derive_region(country_col: F.Column) -> F.Column:
    """Group countries into standard geographic sales regions."""
    c = F.upper(F.coalesce(country_col, F.lit("")))
    return (
        F.when(c == "UNITED KINGDOM", F.lit("United Kingdom"))
        .when(
            c.isin(
                "FRANCE",
                "GERMANY",
                "NETHERLANDS",
                "BELGIUM",
                "SWITZERLAND",
                "AUSTRIA",
                "EIRE",
                "IRELAND",
                "CHANNEL ISLANDS",
            ),
            F.lit("Western Europe"),
        )
        .when(
            c.isin("NORWAY", "SWEDEN", "DENMARK", "FINLAND", "ICELAND"),
            F.lit("Northern Europe"),
        )
        .when(
            c.isin("SPAIN", "PORTUGAL", "ITALY", "GREECE", "MALTA", "CYPRUS"),
            F.lit("Southern Europe"),
        )
        .when(
            c.isin("POLAND", "CZECH REPUBLIC", "LITHUANIA", "EUROPEAN COMMUNITY"),
            F.lit("Central & Eastern Europe"),
        )
        .when(
            c.isin("AUSTRALIA", "JAPAN", "SINGAPORE", "HONG KONG"),
            F.lit("Asia-Pacific"),
        )
        .when(
            c.isin("USA", "CANADA", "BRAZIL"),
            F.lit("Americas"),
        )
        .when(
            c.isin("ISRAEL", "UNITED ARAB EMIRATES", "SAUDI ARABIA", "LEBANON", "BAHRAIN", "RSA"),
            F.lit("Middle East & Africa"),
        )
        .otherwise(F.lit("Other / Unspecified"))
    )


def _parse_transaction_timestamp(raw_date_col: F.Column) -> F.Column:
    """Parse InvoiceDate across multiple real-world timestamp string formats.

    Uses try_to_timestamp when available (PySpark 4.0+) and falls back to
    to_timestamp (PySpark 3.5 with ANSI disabled) so non-matching formats
    yield NULL instead of aborting the job.
    """
    if hasattr(F, "try_to_timestamp"):
        parsed_candidates = [
            F.try_to_timestamp(raw_date_col, F.lit(fmt)) for fmt in SUPPORTED_DATE_FORMATS
        ]
    else:
        parsed_candidates = [
            F.to_timestamp(raw_date_col, fmt) for fmt in SUPPORTED_DATE_FORMATS
        ]
    return F.coalesce(*parsed_candidates)


def assign_transaction_ids(df: DataFrame) -> DataFrame:
    """Assign deterministic line_sequence and SHA-256 transaction_id to deduplicated rows.

    Orders within each (invoice_no, stock_code) partition by canonical business
    attributes first, falling back to stable (source_file, source_row_num) lineage
    so identical business attributes remain 100% deterministic across reruns and
    Spark partition shuffles.
    """
    line_window = Window.partitionBy("invoice_no", "stock_code").orderBy(
        F.col("transaction_date").asc_nulls_last(),
        F.col("quantity").asc(),
        F.col("unit_price").asc(),
        F.col("description").asc_nulls_last(),
        F.col("customer_id").asc_nulls_last(),
        F.col("country").asc_nulls_last(),
        F.col("source_file").asc(),
        F.col("source_row_num").asc_nulls_last(),
    )

    return df.withColumn("line_sequence", F.row_number().over(line_window)).withColumn(
        "transaction_id",
        F.sha2(
            F.concat_ws(
                "|",
                F.col("invoice_no"),
                F.col("stock_code"),
                F.col("line_sequence").cast(StringType()),
            ),
            256,
        ),
    )


def transform_dataframe(
    raw_df: DataFrame,
    default_batch_id: str | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Transform extracted raw DataFrame into (processed_df, quarantine_df).

    Args:
        raw_df: Raw DataFrame with UCI Online Retail columns plus optional
            source_file, source_row_num, and batch_id metadata columns.
        default_batch_id: Fallback batch_id if raw_df lacks a batch_id column.

    Returns:
        Tuple of (processed_df, quarantine_df).
    """
    df = raw_df

    # Ensure lineage columns exist even when unit tests pass minimal DataFrames.
    if "source_file" not in df.columns:
        df = df.withColumn("source_file", F.lit("in_memory_fixture.csv"))
    if "source_row_num" not in df.columns:
        df = df.withColumn("source_row_num", F.monotonically_increasing_id().cast("int"))
    if "batch_id" not in df.columns:
        df = df.withColumn("batch_id", F.lit(default_batch_id or "manual_batch"))
    elif default_batch_id is not None:
        df = df.withColumn("batch_id", F.coalesce(F.col("batch_id"), F.lit(default_batch_id)))

    # Preserve raw text columns for transparent quarantine auditing.
    staged = (
        df.withColumn("invoice_no_raw", F.col("InvoiceNo").cast(StringType()))
        .withColumn("stock_code_raw", F.col("StockCode").cast(StringType()))
        .withColumn("description_raw", F.col("Description").cast(StringType()))
        .withColumn("quantity_raw", F.col("Quantity").cast(StringType()))
        .withColumn("invoice_date_raw", F.col("InvoiceDate").cast(StringType()))
        .withColumn("unit_price_raw", F.col("UnitPrice").cast(StringType()))
        .withColumn("customer_id_raw", F.col("CustomerID").cast(StringType()))
        .withColumn("country_raw", F.col("Country").cast(StringType()))
        .withColumn("source_file", F.coalesce(F.col("source_file").cast(StringType()), F.lit("unknown")))
        .withColumn("source_row_num", F.col("source_row_num").cast(IntegerType()))
        .withColumn("batch_id", F.col("batch_id").cast(StringType()))
    )

    # Normalize business fields without discarding valid nulls or cancellations.
    cleaned_customer = _null_if_blank(F.col("customer_id_raw"))
    normalized_customer = F.when(
        cleaned_customer.rlike(r"^\d+\.0+$"),
        F.regexp_replace(cleaned_customer, r"\.0+$", ""),
    ).otherwise(cleaned_customer)

    normalized = (
        staged.withColumn("invoice_no", _null_if_blank(F.col("invoice_no_raw")))
        .withColumn("stock_code", _null_if_blank(F.col("stock_code_raw")))
        .withColumn(
            "description",
            _null_if_blank(F.regexp_replace(F.col("description_raw"), r"\s+", " ")),
        )
        .withColumn("customer_id", normalized_customer)
        .withColumn(
            "country",
            F.coalesce(
                _null_if_blank(F.regexp_replace(F.col("country_raw"), r"\s+", " ")),
                F.lit("Unspecified"),
            ),
        )
        .withColumn(
            "quantity",
            F.when(
                F.trim(F.col("quantity_raw")).rlike(r"^[+-]?\d+$"),
                F.trim(F.col("quantity_raw")).cast(IntegerType()),
            ).otherwise(F.lit(None).cast(IntegerType())),
        )
        .withColumn(
            "unit_price",
            F.when(
                F.trim(F.col("unit_price_raw")).rlike(r"^[+-]?\d+(\.\d+)?$"),
                F.trim(F.col("unit_price_raw")).cast(DecimalType(12, 4)),
            ).otherwise(F.lit(None).cast(DecimalType(12, 4))),
        )
        .withColumn(
            "transaction_date",
            _parse_transaction_timestamp(_null_if_blank(F.col("invoice_date_raw"))),
        )
    )

    # Classify SALE vs CANCELLATION using the 'C' prefix on InvoiceNo.
    classified = normalized.withColumn(
        "transaction_type",
        F.when(F.col("invoice_no").isNull(), F.lit("UNKNOWN"))
        .when(F.upper(F.col("invoice_no")).startswith("C"), F.lit("CANCELLATION"))
        .otherwise(F.lit("SALE")),
    )

    # Separate malformed records from valid business records (including NULL CustomerID & cancellations).
    malformed_reason = (
        F.when(F.col("invoice_no").isNull(), F.lit("MISSING_INVOICE_NO"))
        .when(F.col("stock_code").isNull(), F.lit("MISSING_STOCK_CODE"))
        .when(F.col("transaction_date").isNull(), F.lit("INVALID_TRANSACTION_DATE"))
        .when(F.col("unit_price").isNull(), F.lit("NON_NUMERIC_UNIT_PRICE"))
        .when(F.col("unit_price") < F.lit(0), F.lit("NEGATIVE_UNIT_PRICE"))
        .when(F.col("quantity").isNull(), F.lit("NON_NUMERIC_QUANTITY"))
        .when(F.col("quantity") == F.lit(0), F.lit("ZERO_QUANTITY"))
        .when(
            (F.col("transaction_type") == F.lit("SALE")) & (F.col("quantity") < F.lit(0)),
            F.lit("INVALID_SALE_QUANTITY"),
        )
        .when(
            (F.col("transaction_type") == F.lit("CANCELLATION")) & (F.col("quantity") > F.lit(0)),
            F.lit("INVALID_CANCELLATION_QUANTITY"),
        )
        .otherwise(F.lit(None).cast(StringType()))
    )

    evaluated = classified.withColumn("malformed_reason", malformed_reason)

    malformed_df = (
        evaluated.filter(F.col("malformed_reason").isNotNull())
        .withColumn("rejection_reason", F.col("malformed_reason"))
        .withColumn("quarantined_at", F.current_timestamp())
        .select(*QUARANTINE_COLUMNS)
    )

    schema_valid_df = evaluated.filter(F.col("malformed_reason").isNull())

    # Exact duplicate detection on canonicalized business fields; stable tie-break by source lineage.
    dedup_window = Window.partitionBy(*CANONICAL_DEDUP_COLUMNS).orderBy(
        F.col("source_file").asc(),
        F.col("source_row_num").asc_nulls_last(),
    )
    dedup_tagged = schema_valid_df.withColumn("_dup_rank", F.row_number().over(dedup_window))

    exact_dupes_df = (
        dedup_tagged.filter(F.col("_dup_rank") > F.lit(1))
        .withColumn("rejection_reason", F.lit("EXACT_DUPLICATE"))
        .withColumn("quarantined_at", F.current_timestamp())
        .select(*QUARANTINE_COLUMNS)
    )

    unique_valid_df = dedup_tagged.filter(F.col("_dup_rank") == F.lit(1)).drop("_dup_rank")

    # Deterministic line sequence & SHA-256 transaction_id across repeated (invoice_no, stock_code)
    # lines, using source_file + source_row_num as final tie-breaker for identical business rows.
    processed_df = (
        assign_transaction_ids(unique_valid_df)
        .withColumn(
            "total_amount",
            (F.col("quantity").cast(DecimalType(14, 4)) * F.col("unit_price")).cast(
                DecimalType(14, 4)
            ),
        )
        .withColumn(
            "product_category",
            _derive_product_category(F.col("stock_code"), F.col("description")),
        )
        .withColumn("region", _derive_region(F.col("country")))
        .withColumn("is_unidentified_customer", F.col("customer_id").isNull())
        .withColumn("is_zero_unit_price", F.col("unit_price") == F.lit(0))
        .withColumn("transformed_at", F.current_timestamp())
        .select(*PROCESSED_COLUMNS)
    )

    quarantine_df = malformed_df.unionByName(exact_dupes_df)
    return processed_df, quarantine_df


def run_transformation(
    staged_dir: Path | None = None,
    processed_dir: Path | None = None,
    quarantine_dir: Path | None = None,
    reports_dir: Path | None = None,
    batch_id: str | None = None,
    config: PipelineConfig | None = None,
    spark: SparkSession | None = None,
) -> TransformationMetrics:
    """Execute PySpark transformation on staged CSVs and write Parquet outputs."""
    cfg = config or load_config()
    effective_batch_id = batch_id or "latest"

    if staged_dir is None:
        staged_dir = cfg.paths.processed_dir / "_staging" / effective_batch_id
    else:
        staged_dir = Path(staged_dir)

    if not staged_dir.exists():
        raise FileNotFoundError(f"Staged extraction directory does not exist: {staged_dir}")

    effective_processed_dir = Path(processed_dir) if processed_dir else cfg.paths.processed_dir
    effective_quarantine_dir = Path(quarantine_dir) if quarantine_dir else cfg.paths.quarantine_dir
    effective_reports_dir = Path(reports_dir) if reports_dir else cfg.paths.reports_dir

    processed_out = effective_processed_dir / f"sales_transformed_{effective_batch_id}.parquet"
    quarantine_out = effective_quarantine_dir / f"sales_quarantine_{effective_batch_id}.parquet"
    effective_processed_dir.mkdir(parents=True, exist_ok=True)
    effective_quarantine_dir.mkdir(parents=True, exist_ok=True)
    effective_reports_dir.mkdir(parents=True, exist_ok=True)

    logger = get_logger(
        "transformation",
        log_level=cfg.log_level,
        log_file=cfg.paths.logs_dir / "pipeline.log",
        batch_id=effective_batch_id,
    )

    owns_spark = spark is None
    active_spark = spark or create_spark_session(
        app_name=cfg.spark.app_name,
        master=cfg.spark.master,
        driver_memory=cfg.spark.driver_memory,
        shuffle_partitions=cfg.spark.shuffle_partitions,
    )

    try:
        csv_glob = str(staged_dir / "*.csv")
        logger.info("Reading staged CSV files from %s", csv_glob)
        raw_df = (
            active_spark.read.option("header", "true")
            .option("quote", '"')
            .option("escape", '"')
            .option("multiLine", "false")
            .schema(EXTRACTED_CSV_SCHEMA)
            .csv(csv_glob)
        )

        processed_df, quarantine_df = transform_dataframe(
            raw_df,
            default_batch_id=effective_batch_id,
        )

        processed_df = processed_df.cache()
        quarantine_df = quarantine_df.cache()

        # Compute exact metrics before writing Parquet.
        proc_stats = processed_df.agg(
            F.count("*").alias("accepted_count"),
            F.sum(F.when(F.col("transaction_type") == "SALE", 1).otherwise(0)).alias("sales_count"),
            F.sum(F.when(F.col("transaction_type") == "CANCELLATION", 1).otherwise(0)).alias(
                "cancellations_count"
            ),
            F.sum(F.when(F.col("is_unidentified_customer"), 1).otherwise(0)).alias(
                "unidentified_count"
            ),
            F.sum(F.when(F.col("is_zero_unit_price"), 1).otherwise(0)).alias("zero_price_count"),
        ).collect()[0]

        reason_rows = (
            quarantine_df.groupBy("rejection_reason")
            .count()
            .orderBy("rejection_reason")
            .collect()
        )
        reason_breakdown = {row["rejection_reason"]: int(row["count"]) for row in reason_rows}
        quarantined_count = sum(reason_breakdown.values())
        exact_dupes_count = reason_breakdown.get("EXACT_DUPLICATE", 0)
        malformed_count = quarantined_count - exact_dupes_count

        accepted_count = int(proc_stats["accepted_count"] or 0)
        sales_count = int(proc_stats["sales_count"] or 0)
        cancellations_count = int(proc_stats["cancellations_count"] or 0)
        unidentified_count = int(proc_stats["unidentified_count"] or 0)
        zero_price_count = int(proc_stats["zero_price_count"] or 0)
        total_source_rows = accepted_count + quarantined_count

        logger.info(
            "Writing %d processed rows to %s",
            accepted_count,
            processed_out,
        )
        processed_df.write.mode("overwrite").parquet(str(processed_out))

        logger.info(
            "Writing %d quarantined rows to %s",
            quarantined_count,
            quarantine_out,
        )
        quarantine_df.write.mode("overwrite").parquet(str(quarantine_out))

        processed_df.unpersist()
        quarantine_df.unpersist()

        metrics = TransformationMetrics(
            batch_id=effective_batch_id,
            staged_dir=str(staged_dir.resolve()),
            processed_path=str(processed_out.resolve()),
            quarantine_path=str(quarantine_out.resolve()),
            total_source_rows=total_source_rows,
            accepted_records_count=accepted_count,
            valid_sales_count=sales_count,
            cancellations_count=cancellations_count,
            quarantined_records_count=quarantined_count,
            malformed_records_count=malformed_count,
            exact_duplicates_count=exact_dupes_count,
            unidentified_customers_count=unidentified_count,
            zero_unit_price_count=zero_price_count,
            quarantine_reason_breakdown=reason_breakdown,
            transformed_at=datetime.now(timezone.utc).isoformat(),
        )

        metrics_path = effective_reports_dir / f"transformation_metrics_{effective_batch_id}.json"
        with metrics_path.open("w", encoding="utf-8") as mf:
            json.dump(metrics.to_dict(), mf, indent=2)

        logger.info(
            "Transformation complete | total=%d | accepted=%d (sales=%d, cancellations=%d) | "
            "quarantined=%d (malformed=%d, exact_dupes=%d) | unidentified_cust=%d | zero_price=%d",
            total_source_rows,
            accepted_count,
            sales_count,
            cancellations_count,
            quarantined_count,
            malformed_count,
            exact_dupes_count,
            unidentified_count,
            zero_price_count,
        )
        return metrics
    finally:
        if owns_spark:
            active_spark.stop()


if __name__ == "__main__":
    from src.extraction.extract import extract_raw_files

    manifest = extract_raw_files()
    result = run_transformation(staged_dir=Path(manifest.staged_dir), batch_id=manifest.batch_id)
    print(json.dumps(result.to_dict(), indent=2))
