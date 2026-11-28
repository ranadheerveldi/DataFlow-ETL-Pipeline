-- ==============================================================================
-- DataFlow Analytics 07: Sales Quantity, Category & Daily Transaction Trends
-- Database: dataflow_dw (Read-Only SELECT)
-- Purpose: Provides daily sales series (with 7-day moving average), day-of-week
--          activity distribution, and category-level revenue/quantity rollups.
-- ==============================================================================

-- 7A. Daily Sales & Transaction Trend with 7-Day Rolling Average Net Revenue
WITH daily_sales AS (
    SELECT
        DATE_TRUNC('day', transaction_date)::DATE                          AS sales_date,
        COUNT(*)                                                           AS total_lines,
        COUNT(DISTINCT invoice_no) FILTER (WHERE transaction_type = 'SALE')
                                                                           AS sale_invoices,
        COUNT(DISTINCT invoice_no) FILTER (WHERE transaction_type = 'CANCELLATION')
                                                                           AS cancellation_invoices,
        COALESCE(SUM(quantity) FILTER (WHERE transaction_type = 'SALE'), 0)
                                                                           AS gross_units_sold,
        COALESCE(SUM(quantity), 0)                                         AS net_units_sold,
        ROUND(COALESCE(SUM(total_amount) FILTER (WHERE transaction_type = 'SALE'), 0), 2)
                                                                           AS gross_sales,
        ROUND(COALESCE(ABS(SUM(total_amount) FILTER (WHERE transaction_type = 'CANCELLATION')), 0), 2)
                                                                           AS refunds,
        ROUND(COALESCE(SUM(total_amount), 0), 2)                           AS net_revenue
    FROM sales_transactions
    GROUP BY DATE_TRUNC('day', transaction_date)::DATE
)
SELECT
    sales_date,
    total_lines,
    sale_invoices,
    cancellation_invoices,
    gross_units_sold,
    net_units_sold,
    gross_sales,
    refunds,
    net_revenue,
    ROUND(
        AVG(net_revenue) OVER (
            ORDER BY sales_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ),
        2
    )                                                                      AS rolling_7d_avg_net_revenue
FROM daily_sales
ORDER BY sales_date;

-- 7B. Day-of-Week Sales Activity Profile
SELECT
    EXTRACT(ISODOW FROM transaction_date)::INTEGER                         AS iso_day_of_week,
    TO_CHAR(transaction_date, 'FMDay')                                     AS day_name,
    COUNT(*) FILTER (WHERE transaction_type = 'SALE')                      AS sale_lines,
    COUNT(DISTINCT invoice_no) FILTER (WHERE transaction_type = 'SALE')    AS sale_invoices,
    COALESCE(SUM(quantity) FILTER (WHERE transaction_type = 'SALE'), 0)    AS gross_units_sold,
    ROUND(COALESCE(SUM(total_amount), 0), 2)                               AS net_revenue
FROM sales_transactions
GROUP BY EXTRACT(ISODOW FROM transaction_date)::INTEGER, TO_CHAR(transaction_date, 'FMDay')
ORDER BY iso_day_of_week;

-- 7C. Product Category Sales & Quantity Summary
SELECT
    p.product_category,
    COUNT(DISTINCT p.stock_code)                                           AS sku_count,
    COUNT(*) FILTER (WHERE st.transaction_type = 'SALE')                   AS sale_lines,
    COUNT(*) FILTER (WHERE st.transaction_type = 'CANCELLATION')           AS cancellation_lines,
    COALESCE(SUM(st.quantity) FILTER (WHERE st.transaction_type = 'SALE'), 0)
                                                                           AS gross_units_sold,
    COALESCE(SUM(st.quantity), 0)                                          AS net_units_sold,
    ROUND(COALESCE(SUM(st.total_amount) FILTER (WHERE st.transaction_type = 'SALE'), 0), 2)
                                                                           AS gross_sales,
    ROUND(COALESCE(ABS(SUM(st.total_amount) FILTER (WHERE st.transaction_type = 'CANCELLATION')), 0), 2)
                                                                           AS refunds,
    ROUND(COALESCE(SUM(st.total_amount), 0), 2)                            AS net_revenue
FROM sales_transactions st
INNER JOIN products p
    ON p.stock_code = st.stock_code
GROUP BY p.product_category
ORDER BY net_revenue DESC;
