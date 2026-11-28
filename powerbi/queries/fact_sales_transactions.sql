-- ==============================================================================
-- Power BI Star Schema Fact Table: fact_sales_transactions
-- Source Database: dataflow_dw (Read-Only SELECT)
-- Grain: 1 row per unique transaction_id (invoice line item, 535,303 rows)
-- Notes:
--   - Preserves both SALE (positive) and CANCELLATION (negative) rows.
--   - Normalizes customer_key = NULLIF(UPPER(TRIM(st.customer_id)), '') while
--     preserving NULL for the 133,699 unidentified/guest checkouts and
--     retaining raw_customer_id for lineage.
--   - Normalizes product_key = UPPER(TRIM(st.stock_code)) to match dim_products
--     1:1 under Power BI's case-insensitive engine while retaining raw_stock_code.
--   - Adds date_key and is_partial_month (Dec 1-9, 2011) for Power BI filtering.
-- ==============================================================================

SELECT
    st.transaction_id,
    st.invoice_no,
    UPPER(TRIM(st.stock_code))                                             AS product_key,
    st.stock_code                                                          AS raw_stock_code,
    NULLIF(UPPER(TRIM(st.customer_id)), '')                                AS customer_key,
    st.customer_id                                                         AS raw_customer_id,
    st.transaction_type,
    st.line_sequence,
    COALESCE(st.description, 'Unspecified')                                AS line_description,
    st.quantity,
    st.unit_price,
    st.total_amount,
    st.transaction_date,
    st.transaction_date::DATE                                              AS date_key,
    DATE_TRUNC('month', st.transaction_date)::DATE                         AS sales_month,
    (DATE_TRUNC('month', st.transaction_date)::DATE = DATE '2011-12-01')   AS is_partial_month,
    st.country,
    st.region,
    st.is_unidentified_customer,
    CASE
        WHEN st.is_unidentified_customer THEN 'Unidentified / Guest (NULL CustomerID)'
        ELSE 'Identified Customer'
    END                                                                    AS customer_segment,
    st.is_zero_unit_price,
    st.batch_id
FROM sales_transactions st;
