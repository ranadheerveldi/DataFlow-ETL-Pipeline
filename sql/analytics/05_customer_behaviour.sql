-- ==============================================================================
-- DataFlow Analytics 05: Customer Purchasing Behaviour
-- Database: dataflow_dw (Read-Only SELECT)
-- Purpose: Separates identified customers from NULL CustomerID (guest/unidentified)
--          transactions, ranks top identified customers, and profiles order frequency.
-- ==============================================================================

-- 5A. Identified vs Unidentified (NULL CustomerID) Revenue & Volume Split
SELECT
    CASE
        WHEN st.customer_id IS NULL THEN 'Unidentified / Guest (NULL CustomerID)'
        ELSE 'Identified Customers'
    END                                                                    AS customer_segment,
    COUNT(DISTINCT st.customer_id)                                         AS distinct_customers,
    COUNT(*)                                                               AS total_line_items,
    COUNT(DISTINCT st.invoice_no) FILTER (WHERE st.transaction_type = 'SALE')
                                                                           AS sale_invoices,
    COUNT(DISTINCT st.invoice_no) FILTER (WHERE st.transaction_type = 'CANCELLATION')
                                                                           AS cancellation_invoices,
    ROUND(COALESCE(SUM(st.total_amount) FILTER (WHERE st.transaction_type = 'SALE'), 0), 2)
                                                                           AS gross_sales,
    ROUND(COALESCE(ABS(SUM(st.total_amount) FILTER (WHERE st.transaction_type = 'CANCELLATION')), 0), 2)
                                                                           AS refunds,
    ROUND(COALESCE(SUM(st.total_amount), 0), 2)                            AS net_revenue,
    ROUND(
        100.0 * COALESCE(SUM(st.total_amount), 0)
        / NULLIF(SUM(SUM(st.total_amount)) OVER (), 0),
        2
    )                                                                      AS net_revenue_share_pct
FROM sales_transactions st
GROUP BY CASE
    WHEN st.customer_id IS NULL THEN 'Unidentified / Guest (NULL CustomerID)'
    ELSE 'Identified Customers'
END
ORDER BY net_revenue DESC;

-- 5B. Top 20 Identified Customers by Net Revenue (Excludes NULL CustomerIDs via INNER JOIN)
SELECT
    c.customer_id,
    c.country,
    c.region,
    COUNT(DISTINCT st.invoice_no) FILTER (WHERE st.transaction_type = 'SALE')
                                                                           AS sale_orders,
    COUNT(DISTINCT st.invoice_no) FILTER (WHERE st.transaction_type = 'CANCELLATION')
                                                                           AS cancellation_orders,
    COUNT(*)                                                               AS total_line_items,
    COALESCE(SUM(st.quantity), 0)                                          AS net_units_purchased,
    ROUND(COALESCE(SUM(st.total_amount) FILTER (WHERE st.transaction_type = 'SALE'), 0), 2)
                                                                           AS gross_spend,
    ROUND(COALESCE(ABS(SUM(st.total_amount) FILTER (WHERE st.transaction_type = 'CANCELLATION')), 0), 2)
                                                                           AS total_refunds,
    ROUND(COALESCE(SUM(st.total_amount), 0), 2)                            AS net_spend,
    ROUND(
        COALESCE(SUM(st.total_amount) FILTER (WHERE st.transaction_type = 'SALE'), 0)
        / NULLIF(COUNT(DISTINCT st.invoice_no) FILTER (WHERE st.transaction_type = 'SALE'), 0),
        2
    )                                                                      AS avg_order_value,
    c.first_seen_at,
    c.last_seen_at,
    EXTRACT(DAY FROM (c.last_seen_at - c.first_seen_at))::INTEGER          AS active_tenure_days
FROM sales_transactions st
INNER JOIN customers c
    ON c.customer_id = st.customer_id
GROUP BY c.customer_id, c.country, c.region, c.first_seen_at, c.last_seen_at
ORDER BY net_spend DESC
LIMIT 20;

-- 5C. Identified Customer Purchase Frequency Segmentation
WITH customer_orders AS (
    SELECT
        c.customer_id,
        COUNT(DISTINCT st.invoice_no) FILTER (WHERE st.transaction_type = 'SALE')
                                                                           AS sale_orders,
        ROUND(COALESCE(SUM(st.total_amount), 0), 2)                        AS net_spend
    FROM customers c
    LEFT JOIN sales_transactions st
        ON st.customer_id = c.customer_id
    GROUP BY c.customer_id
)
SELECT
    CASE
        WHEN sale_orders = 0 THEN '0 Sale Orders (Cancellation Only)'
        WHEN sale_orders = 1 THEN '1 Order (One-Time)'
        WHEN sale_orders BETWEEN 2 AND 3 THEN '2-3 Orders (Repeat)'
        WHEN sale_orders BETWEEN 4 AND 10 THEN '4-10 Orders (Loyal)'
        ELSE '11+ Orders (VIP / Wholesale)'
    END                                                                    AS frequency_tier,
    COUNT(*)                                                               AS customer_count,
    ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2)          AS customer_share_pct,
    ROUND(SUM(net_spend), 2)                                               AS tier_net_revenue,
    ROUND(AVG(net_spend), 2)                                               AS avg_customer_net_spend
FROM customer_orders
GROUP BY 1
ORDER BY tier_net_revenue DESC;
