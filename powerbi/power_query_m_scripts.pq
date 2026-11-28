// ==============================================================================
// DataFlow Power BI Desktop - Power Query (M) Source Scripts
// Instructions:
//   1. Create two Power BI Parameters: PgHost ("localhost") and PgDatabase ("dataflow_dw").
//   2. For each query below, create a Blank Query -> Advanced Editor -> paste script.
//   3. Authenticate once using PostgreSQL Database credentials (dataflow_user).
//   4. If localhost PostgreSQL 18.4 has SSL disabled, uncheck "Encrypt connections"
//      under File -> Options and settings -> Data source settings -> Edit Permissions.
//   5. Ensure "Include relationship columns" is off and configure Star Schema joins.
// ==============================================================================

// ------------------------------------------------------------------------------
// Query 1: fact_sales_transactions
// ------------------------------------------------------------------------------
let
    Source = PostgreSQL.Database(PgHost, PgDatabase),
    NativeQuery = Value.NativeQuery(
        Source,
        "SELECT
            st.transaction_id,
            st.invoice_no,
            UPPER(TRIM(st.stock_code)) AS product_key,
            st.stock_code AS raw_stock_code,
            NULLIF(UPPER(TRIM(st.customer_id)), '') AS customer_key,
            st.customer_id AS raw_customer_id,
            st.transaction_type,
            st.line_sequence,
            COALESCE(st.description, 'Unspecified') AS line_description,
            st.quantity,
            st.unit_price,
            st.total_amount,
            st.transaction_date,
            st.transaction_date::DATE AS date_key,
            DATE_TRUNC('month', st.transaction_date)::DATE AS sales_month,
            (DATE_TRUNC('month', st.transaction_date)::DATE = DATE '2011-12-01') AS is_partial_month,
            st.country,
            st.region,
            st.is_unidentified_customer,
            CASE
                WHEN st.is_unidentified_customer THEN 'Unidentified / Guest (NULL CustomerID)'
                ELSE 'Identified Customer'
            END AS customer_segment,
            st.is_zero_unit_price,
            st.batch_id
        FROM sales_transactions st",
        null,
        [EnableFolding = false]
    )
in
    NativeQuery

// ------------------------------------------------------------------------------
// Query 2: dim_products
// ------------------------------------------------------------------------------
let
    Source = PostgreSQL.Database(PgHost, PgDatabase),
    NativeQuery = Value.NativeQuery(
        Source,
        "WITH fact_sku_stats AS (
            SELECT
                st.stock_code,
                COUNT(*) AS tx_count
            FROM sales_transactions st
            GROUP BY st.stock_code
        ),
        sku_variants AS (
            SELECT
                UPPER(TRIM(p.stock_code)) AS product_key,
                STRING_AGG(DISTINCT p.stock_code, ', ' ORDER BY p.stock_code) AS source_stock_codes,
                COUNT(*)::INTEGER AS source_variant_count
            FROM products p
            GROUP BY UPPER(TRIM(p.stock_code))
        ),
        ranked_products AS (
            SELECT
                UPPER(TRIM(p.stock_code)) AS product_key,
                p.stock_code,
                p.description,
                p.product_category,
                p.latest_unit_price,
                ROW_NUMBER() OVER (
                    PARTITION BY UPPER(TRIM(p.stock_code))
                    ORDER BY
                        CASE
                            WHEN p.description IS NOT NULL
                             AND TRIM(p.description) <> ''
                             AND LOWER(TRIM(p.description)) NOT IN ('amazon', 'check', '?')
                            THEN 0
                            ELSE 1
                        END ASC,
                        CASE WHEN p.latest_unit_price > 0 THEN 0 ELSE 1 END ASC,
                        COALESCE(fs.tx_count, 0) DESC,
                        CASE WHEN p.stock_code = UPPER(TRIM(p.stock_code)) THEN 0 ELSE 1 END ASC,
                        p.stock_code ASC
                ) AS rn
            FROM products p
            LEFT JOIN fact_sku_stats fs ON fs.stock_code = p.stock_code
        )
        SELECT
            rp.product_key,
            rp.product_key AS stock_code,
            COALESCE(rp.description, 'Unspecified Product') AS product_description,
            rp.product_category,
            CASE
                WHEN rp.product_key IN (
                    'POST', 'DOT', 'M', 'D', 'BANK CHARGES',
                    'CRUK', 'AMAZONFEE', 'S', 'B', 'C2'
                )
                  OR rp.product_category = 'Fees & Adjustments'
                THEN FALSE
                ELSE TRUE
            END AS is_merchandise,
            CASE
                WHEN rp.product_key IN (
                    'POST', 'DOT', 'M', 'D', 'BANK CHARGES',
                    'CRUK', 'AMAZONFEE', 'S', 'B', 'C2'
                )
                  OR rp.product_category = 'Fees & Adjustments'
                THEN 'Non-Merchandise (Fee / Postage / Adjustment)'
                ELSE 'Merchandise SKU'
            END AS sku_classification,
            rp.latest_unit_price,
            sv.source_stock_codes,
            sv.source_variant_count
        FROM ranked_products rp
        JOIN sku_variants sv ON sv.product_key = rp.product_key
        WHERE rp.rn = 1
        ORDER BY rp.product_key",
        null,
        [EnableFolding = false]
    )
in
    NativeQuery

// ------------------------------------------------------------------------------
// Query 3: dim_customers
// ------------------------------------------------------------------------------
let
    Source = PostgreSQL.Database(PgHost, PgDatabase),
    NativeQuery = Value.NativeQuery(
        Source,
        "WITH customer_order_counts AS (
            SELECT
                NULLIF(UPPER(TRIM(c.customer_id)), '') AS customer_key,
                c.customer_id,
                c.country,
                c.region,
                c.first_seen_at,
                c.last_seen_at,
                COUNT(DISTINCT st.invoice_no) FILTER (WHERE st.transaction_type = 'SALE') AS lifetime_sale_orders,
                COUNT(DISTINCT st.invoice_no) FILTER (WHERE st.transaction_type = 'CANCELLATION') AS lifetime_cancellation_orders
            FROM customers c
            LEFT JOIN sales_transactions st
                ON NULLIF(UPPER(TRIM(st.customer_id)), '') = NULLIF(UPPER(TRIM(c.customer_id)), '')
            GROUP BY
                NULLIF(UPPER(TRIM(c.customer_id)), ''),
                c.customer_id,
                c.country,
                c.region,
                c.first_seen_at,
                c.last_seen_at
        )
        SELECT
            customer_key,
            customer_id,
            country,
            region,
            first_seen_at,
            last_seen_at,
            EXTRACT(DAY FROM (last_seen_at - first_seen_at))::INTEGER AS active_tenure_days,
            lifetime_sale_orders,
            lifetime_cancellation_orders,
            CASE
                WHEN lifetime_sale_orders = 0 THEN '0 Sale Orders (Cancellation Only)'
                WHEN lifetime_sale_orders = 1 THEN '1 Order (One-Time)'
                WHEN lifetime_sale_orders BETWEEN 2 AND 3 THEN '2-3 Orders (Repeat)'
                WHEN lifetime_sale_orders BETWEEN 4 AND 10 THEN '4-10 Orders (Loyal)'
                ELSE '11+ Orders (VIP / Wholesale)'
            END AS frequency_tier
        FROM customer_order_counts",
        null,
        [EnableFolding = false]
    )
in
    NativeQuery

// ------------------------------------------------------------------------------
// Query 4: dim_date
// ------------------------------------------------------------------------------
let
    Source = PostgreSQL.Database(PgHost, PgDatabase),
    NativeQuery = Value.NativeQuery(
        Source,
        "SELECT
            d::DATE AS date_key,
            EXTRACT(YEAR FROM d)::INTEGER AS year,
            EXTRACT(QUARTER FROM d)::INTEGER AS quarter_num,
            'Q' || EXTRACT(QUARTER FROM d)::TEXT || ' ' || EXTRACT(YEAR FROM d)::TEXT AS year_quarter,
            EXTRACT(MONTH FROM d)::INTEGER AS month_num,
            TO_CHAR(d, 'Mon') AS month_short,
            TO_CHAR(d, 'FMMonth') AS month_name,
            TO_CHAR(d, 'YYYY-MM') AS year_month,
            (EXTRACT(YEAR FROM d)::INTEGER * 100 + EXTRACT(MONTH FROM d)::INTEGER) AS year_month_sort,
            DATE_TRUNC('month', d)::DATE AS month_start_date,
            EXTRACT(ISODOW FROM d)::INTEGER AS iso_day_of_week,
            TO_CHAR(d, 'FMDay') AS day_name,
            (EXTRACT(ISODOW FROM d) IN (6, 7)) AS is_weekend,
            (DATE_TRUNC('month', d)::DATE = DATE '2011-12-01') AS is_partial_month
        FROM GENERATE_SERIES(DATE '2010-12-01', DATE '2011-12-31', INTERVAL '1 day') AS gs(d)
        ORDER BY date_key",
        null,
        [EnableFolding = false]
    )
in
    NativeQuery

// ------------------------------------------------------------------------------
// Query 5: pipeline_audit_summary
// ------------------------------------------------------------------------------
let
    Source = PostgreSQL.Database(PgHost, PgDatabase),
    NativeQuery = Value.NativeQuery(
        Source,
        "SELECT
            audit_id,
            batch_id,
            run_number,
            executed_at,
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
            duration_seconds
        FROM pipeline_audit
        ORDER BY executed_at DESC, audit_id DESC",
        null,
        [EnableFolding = false]
    )
in
    NativeQuery
