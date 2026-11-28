-- ==============================================================================
-- DataFlow Analytics 04: Top 10 Best-Selling Products
-- Database: dataflow_dw (Read-Only SELECT)
-- Purpose: Joins sales_transactions with products (many-to-one PK join) to
--          rank the top 10 products by net revenue and by net units sold.
-- ==============================================================================

-- 4A. Top 10 Products by Net Revenue
SELECT
    p.stock_code,
    COALESCE(p.description, 'Unspecified Product')                         AS product_description,
    p.product_category,
    COUNT(*) FILTER (WHERE st.transaction_type = 'SALE')                   AS sale_line_items,
    COUNT(*) FILTER (WHERE st.transaction_type = 'CANCELLATION')           AS cancellation_line_items,
    COUNT(DISTINCT st.invoice_no) FILTER (WHERE st.transaction_type = 'SALE')
                                                                           AS distinct_sale_invoices,
    COALESCE(SUM(st.quantity) FILTER (WHERE st.transaction_type = 'SALE'), 0)
                                                                           AS gross_units_sold,
    COALESCE(ABS(SUM(st.quantity) FILTER (WHERE st.transaction_type = 'CANCELLATION')), 0)
                                                                           AS cancelled_units,
    COALESCE(SUM(st.quantity), 0)                                          AS net_units_sold,
    ROUND(COALESCE(SUM(st.total_amount) FILTER (WHERE st.transaction_type = 'SALE'), 0), 2)
                                                                           AS gross_sales,
    ROUND(COALESCE(ABS(SUM(st.total_amount) FILTER (WHERE st.transaction_type = 'CANCELLATION')), 0), 2)
                                                                           AS refunds,
    ROUND(COALESCE(SUM(st.total_amount), 0), 2)                            AS net_revenue
FROM sales_transactions st
INNER JOIN products p
    ON p.stock_code = st.stock_code
GROUP BY p.stock_code, p.description, p.product_category
ORDER BY net_revenue DESC
LIMIT 10;

-- 4B. Top 10 Products by Net Units Sold
SELECT
    p.stock_code,
    COALESCE(p.description, 'Unspecified Product')                         AS product_description,
    p.product_category,
    COALESCE(SUM(st.quantity) FILTER (WHERE st.transaction_type = 'SALE'), 0)
                                                                           AS gross_units_sold,
    COALESCE(ABS(SUM(st.quantity) FILTER (WHERE st.transaction_type = 'CANCELLATION')), 0)
                                                                           AS cancelled_units,
    COALESCE(SUM(st.quantity), 0)                                          AS net_units_sold,
    ROUND(COALESCE(SUM(st.total_amount), 0), 2)                            AS net_revenue
FROM sales_transactions st
INNER JOIN products p
    ON p.stock_code = st.stock_code
GROUP BY p.stock_code, p.description, p.product_category
ORDER BY net_units_sold DESC
LIMIT 10;
