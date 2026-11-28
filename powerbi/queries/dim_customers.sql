-- ==============================================================================
-- Power BI Star Schema Dimension: dim_customers
-- Source Database: dataflow_dw (Read-Only SELECT)
-- Grain: 1 row per unique canonical customer_key = NULLIF(UPPER(TRIM(customer_id)), '')
--        (4,372 identified customers; preserves customer_id for display)
-- Notes:
--   - NULL customer_key transactions (133,699 guest rows) remain in
--     fact_sales_transactions and match no row here (single-direction 1:*
--     relationship preserves unidentified/guest totals cleanly).
--   - Pre-computes lifetime frequency tier for Customer Analytics slicers.
-- ==============================================================================

WITH customer_order_counts AS (
    SELECT
        NULLIF(UPPER(TRIM(c.customer_id)), '')                             AS customer_key,
        c.customer_id,
        c.country,
        c.region,
        c.first_seen_at,
        c.last_seen_at,
        COUNT(DISTINCT st.invoice_no) FILTER (WHERE st.transaction_type = 'SALE')
                                                                           AS lifetime_sale_orders,
        COUNT(DISTINCT st.invoice_no) FILTER (WHERE st.transaction_type = 'CANCELLATION')
                                                                           AS lifetime_cancellation_orders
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
    EXTRACT(DAY FROM (last_seen_at - first_seen_at))::INTEGER              AS active_tenure_days,
    lifetime_sale_orders,
    lifetime_cancellation_orders,
    CASE
        WHEN lifetime_sale_orders = 0 THEN '0 Sale Orders (Cancellation Only)'
        WHEN lifetime_sale_orders = 1 THEN '1 Order (One-Time)'
        WHEN lifetime_sale_orders BETWEEN 2 AND 3 THEN '2-3 Orders (Repeat)'
        WHEN lifetime_sale_orders BETWEEN 4 AND 10 THEN '4-10 Orders (Loyal)'
        ELSE '11+ Orders (VIP / Wholesale)'
    END                                                                    AS frequency_tier
FROM customer_order_counts;
