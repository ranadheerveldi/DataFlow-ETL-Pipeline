-- ==============================================================================
-- DataFlow Analytics 06: Cancellation and Refund Analysis
-- Database: dataflow_dw (Read-Only SELECT)
-- Purpose: Quantifies cancellation volumes, refund rates over time, most
--          frequently cancelled products, and country-level refund exposure.
-- ==============================================================================

-- 6A. Monthly Cancellation & Refund Rate Trend
SELECT
    DATE_TRUNC('month', transaction_date)::DATE                            AS sales_month,
    TO_CHAR(DATE_TRUNC('month', transaction_date), 'YYYY-MM')              AS year_month,
    COUNT(DISTINCT invoice_no) FILTER (WHERE transaction_type = 'SALE')    AS sale_invoices,
    COUNT(DISTINCT invoice_no) FILTER (WHERE transaction_type = 'CANCELLATION')
                                                                           AS cancellation_invoices,
    COUNT(*) FILTER (WHERE transaction_type = 'CANCELLATION')              AS cancellation_lines,
    COALESCE(ABS(SUM(quantity) FILTER (WHERE transaction_type = 'CANCELLATION')), 0)
                                                                           AS returned_units,
    ROUND(COALESCE(SUM(total_amount) FILTER (WHERE transaction_type = 'SALE'), 0), 2)
                                                                           AS gross_sales,
    ROUND(COALESCE(ABS(SUM(total_amount) FILTER (WHERE transaction_type = 'CANCELLATION')), 0), 2)
                                                                           AS refund_amount,
    ROUND(
        100.0 * COALESCE(ABS(SUM(total_amount) FILTER (WHERE transaction_type = 'CANCELLATION')), 0)
        / NULLIF(SUM(total_amount) FILTER (WHERE transaction_type = 'SALE'), 0),
        2
    )                                                                      AS refund_rate_pct
FROM sales_transactions
GROUP BY DATE_TRUNC('month', transaction_date)
ORDER BY sales_month;

-- 6B. Top 10 Products by Total Refund Amount
SELECT
    p.stock_code,
    COALESCE(p.description, 'Unspecified Product')                         AS product_description,
    p.product_category,
    COUNT(*)                                                               AS cancellation_lines,
    COUNT(DISTINCT st.invoice_no)                                          AS cancellation_invoices,
    ABS(SUM(st.quantity))                                                  AS total_returned_units,
    ROUND(ABS(SUM(st.total_amount)), 2)                                    AS total_refund_amount
FROM sales_transactions st
INNER JOIN products p
    ON p.stock_code = st.stock_code
WHERE st.transaction_type = 'CANCELLATION'
GROUP BY p.stock_code, p.description, p.product_category
ORDER BY total_refund_amount DESC
LIMIT 10;

-- 6C. Top 10 Countries by Refund Amount & Local Refund Rate
SELECT
    country,
    region,
    COUNT(DISTINCT invoice_no) FILTER (WHERE transaction_type = 'CANCELLATION')
                                                                           AS cancellation_invoices,
    COALESCE(ABS(SUM(quantity) FILTER (WHERE transaction_type = 'CANCELLATION')), 0)
                                                                           AS returned_units,
    ROUND(COALESCE(SUM(total_amount) FILTER (WHERE transaction_type = 'SALE'), 0), 2)
                                                                           AS gross_sales,
    ROUND(COALESCE(ABS(SUM(total_amount) FILTER (WHERE transaction_type = 'CANCELLATION')), 0), 2)
                                                                           AS refund_amount,
    ROUND(
        100.0 * COALESCE(ABS(SUM(total_amount) FILTER (WHERE transaction_type = 'CANCELLATION')), 0)
        / NULLIF(SUM(total_amount) FILTER (WHERE transaction_type = 'SALE'), 0),
        2
    )                                                                      AS refund_rate_pct
FROM sales_transactions
GROUP BY country, region
HAVING COUNT(*) FILTER (WHERE transaction_type = 'CANCELLATION') > 0
ORDER BY refund_amount DESC
LIMIT 10;
