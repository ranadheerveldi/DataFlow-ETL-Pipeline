-- ==============================================================================
-- DataFlow ETL Pipeline - PostgreSQL Data Warehouse Schema
-- Target Database: dataflow_dw (separate from Airflow metadata database)
-- Compatible with PostgreSQL 15+ (verified for PostgreSQL 18.4)
-- ==============================================================================

-- 1. Identified Customers Dimension
-- Note: Unidentified/guest transactions (customer_id IS NULL) are preserved in
-- sales_transactions via a nullable foreign key and are NOT inserted here.
CREATE TABLE IF NOT EXISTS customers (
    customer_id     VARCHAR(32)  PRIMARY KEY,
    country         VARCHAR(100) NOT NULL,
    region          VARCHAR(64)  NOT NULL,
    first_seen_at   TIMESTAMP    NOT NULL,
    last_seen_at    TIMESTAMP    NOT NULL,
    last_batch_id   VARCHAR(64)  NOT NULL,
    ingested_at     TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_customers_region ON customers (region);
CREATE INDEX IF NOT EXISTS idx_customers_country ON customers (country);

-- 2. Products Dimension
CREATE TABLE IF NOT EXISTS products (
    stock_code          VARCHAR(32)    PRIMARY KEY,
    description         TEXT,
    product_category    VARCHAR(64)    NOT NULL,
    latest_unit_price   NUMERIC(12, 4) NOT NULL CHECK (latest_unit_price >= 0),
    last_batch_id       VARCHAR(64)    NOT NULL,
    ingested_at         TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_products_category ON products (product_category);

-- 3. Sales Transactions Fact Table (Supports SALE and CANCELLATION + NULL customer_id)
CREATE TABLE IF NOT EXISTS sales_transactions (
    transaction_id           VARCHAR(64)    PRIMARY KEY,
    invoice_no               VARCHAR(32)    NOT NULL,
    stock_code               VARCHAR(32)    NOT NULL
        REFERENCES products (stock_code) ON UPDATE CASCADE ON DELETE RESTRICT,
    customer_id              VARCHAR(32)    NULL
        REFERENCES customers (customer_id) ON UPDATE CASCADE ON DELETE RESTRICT,
    transaction_type         VARCHAR(16)    NOT NULL
        CHECK (transaction_type IN ('SALE', 'CANCELLATION')),
    line_sequence            INTEGER        NOT NULL CHECK (line_sequence >= 1),
    description              TEXT,
    quantity                 INTEGER        NOT NULL,
    unit_price               NUMERIC(12, 4) NOT NULL CHECK (unit_price >= 0),
    total_amount             NUMERIC(14, 4) NOT NULL,
    transaction_date         TIMESTAMP      NOT NULL,
    country                  VARCHAR(100)   NOT NULL,
    region                   VARCHAR(64)    NOT NULL,
    is_unidentified_customer BOOLEAN        NOT NULL,
    is_zero_unit_price       BOOLEAN        NOT NULL,
    source_file              VARCHAR(255)   NOT NULL,
    source_row_num           INTEGER        NOT NULL CHECK (source_row_num >= 1),
    batch_id                 VARCHAR(64)    NOT NULL,
    transformed_at           TIMESTAMP      NOT NULL,
    ingested_at              TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at               TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT chk_sales_tx_quantity_by_type CHECK (
        (transaction_type = 'SALE' AND quantity > 0)
        OR (transaction_type = 'CANCELLATION' AND quantity < 0)
    ),
    CONSTRAINT chk_sales_tx_total_amount CHECK (
        total_amount = ROUND(CAST(quantity AS NUMERIC(14, 4)) * unit_price, 4)
    ),
    CONSTRAINT chk_sales_tx_customer_flag CHECK (
        (customer_id IS NULL AND is_unidentified_customer = TRUE)
        OR (customer_id IS NOT NULL AND is_unidentified_customer = FALSE)
    ),
    CONSTRAINT chk_sales_tx_zero_price_flag CHECK (
        (unit_price = 0 AND is_zero_unit_price = TRUE)
        OR (unit_price > 0 AND is_zero_unit_price = FALSE)
    ),
    CONSTRAINT uq_sales_tx_invoice_stock_seq UNIQUE (invoice_no, stock_code, line_sequence)
);

CREATE INDEX IF NOT EXISTS idx_sales_tx_date ON sales_transactions (transaction_date);
CREATE INDEX IF NOT EXISTS idx_sales_tx_type ON sales_transactions (transaction_type);
CREATE INDEX IF NOT EXISTS idx_sales_tx_customer_id ON sales_transactions (customer_id);
CREATE INDEX IF NOT EXISTS idx_sales_tx_stock_code ON sales_transactions (stock_code);
CREATE INDEX IF NOT EXISTS idx_sales_tx_region ON sales_transactions (region);
CREATE INDEX IF NOT EXISTS idx_sales_tx_invoice_no ON sales_transactions (invoice_no);
CREATE INDEX IF NOT EXISTS idx_sales_tx_batch_id ON sales_transactions (batch_id);

-- 4. Staging Table for Atomic Bulk Loading & Set-Based Upserts
CREATE TABLE IF NOT EXISTS staging_sales_transactions (
    batch_id                 VARCHAR(64)    NOT NULL,
    transaction_id           VARCHAR(64)    NOT NULL,
    invoice_no               VARCHAR(32)    NOT NULL,
    stock_code               VARCHAR(32)    NOT NULL,
    customer_id              VARCHAR(32)    NULL,
    transaction_type         VARCHAR(16)    NOT NULL,
    line_sequence            INTEGER        NOT NULL,
    description              TEXT,
    product_category         VARCHAR(64)    NOT NULL,
    quantity                 INTEGER        NOT NULL,
    unit_price               NUMERIC(12, 4) NOT NULL,
    total_amount             NUMERIC(14, 4) NOT NULL,
    transaction_date         TIMESTAMP      NOT NULL,
    country                  VARCHAR(100)   NOT NULL,
    region                   VARCHAR(64)    NOT NULL,
    is_unidentified_customer BOOLEAN        NOT NULL,
    is_zero_unit_price       BOOLEAN        NOT NULL,
    source_file              VARCHAR(255)   NOT NULL,
    source_row_num           INTEGER        NOT NULL,
    transformed_at           TIMESTAMP      NOT NULL,
    staged_at                TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (batch_id, transaction_id)
);

-- 5. Pipeline Execution & Idempotency Audit Table
CREATE TABLE IF NOT EXISTS pipeline_audit (
    audit_id                     SERIAL         PRIMARY KEY,
    batch_id                     VARCHAR(64)    NOT NULL,
    run_number                   INTEGER        NOT NULL CHECK (run_number >= 1),
    executed_at                  TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    status                       VARCHAR(24)    NOT NULL
        CHECK (status IN ('SUCCESS', 'FAILED', 'REJECTED_BY_DQ')),
    dq_status                    VARCHAR(16)    NOT NULL,
    total_source_rows            INTEGER        NOT NULL CHECK (total_source_rows >= 0),
    processed_records_count      INTEGER        NOT NULL CHECK (processed_records_count >= 0),
    inserted_records_count       INTEGER        NOT NULL CHECK (inserted_records_count >= 0),
    updated_records_count        INTEGER        NOT NULL CHECK (updated_records_count >= 0),
    unchanged_records_count      INTEGER        NOT NULL DEFAULT 0 CHECK (unchanged_records_count >= 0),
    rejected_records_count       INTEGER        NOT NULL CHECK (rejected_records_count >= 0),
    valid_sales_count            INTEGER        NOT NULL CHECK (valid_sales_count >= 0),
    cancellations_count          INTEGER        NOT NULL CHECK (cancellations_count >= 0),
    unidentified_customers_count INTEGER        NOT NULL CHECK (unidentified_customers_count >= 0),
    zero_unit_price_count        INTEGER        NOT NULL CHECK (zero_unit_price_count >= 0),
    exact_duplicates_count       INTEGER        NOT NULL CHECK (exact_duplicates_count >= 0),
    dq_report_path               TEXT,
    duration_seconds             NUMERIC(10, 3),
    error_message                TEXT,

    CONSTRAINT uq_pipeline_audit_batch_run UNIQUE (batch_id, run_number)
);

CREATE INDEX IF NOT EXISTS idx_pipeline_audit_batch_id ON pipeline_audit (batch_id);
CREATE INDEX IF NOT EXISTS idx_pipeline_audit_executed_at ON pipeline_audit (executed_at DESC);
