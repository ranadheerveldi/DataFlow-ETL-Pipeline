-- ==============================================================================
-- DataFlow Analytics 02: Monthly Sales and Revenue Trends
-- Database: dataflow_dw (Read-Only SELECT)
-- Purpose: Tracks monthly gross sales, refunds, net revenue, order counts,
--          units sold, AOV, and month-over-month (MoM) revenue growth.
-- ==============================================================================

WITH monthly_agg AS (
    SELECT
        DATE_TRUNC('month', transaction_date)::DATE                        AS sales_month,
        TO_CHAR(DATE_TRUNC('month', transaction_date), 'YYYY-MM')          AS year_month,
        COUNT(*)                                                           AS total_line_items,
        COUNT(*) FILTER (WHERE transaction_type = 'SALE')                  AS sale_lines,
        COUNT(*) FILTER (WHERE transaction_type = 'CANCELLATION')          AS cancellation_lines,
        COUNT(DISTINCT invoice_no) FILTER (WHERE transaction_type = 'SALE') AS sale_invoices,
        COUNT(DISTINCT customer_id)                                        AS active_identified_customers,
        COALESCE(SUM(quantity) FILTER (WHERE transaction_type = 'SALE'), 0) AS gross_units_sold,
        COALESCE(SUM(quantity), 0)                                         AS net_units_sold,
        ROUND(COALESCE(SUM(total_amount) FILTER (WHERE transaction_type = 'SALE'), 0), 2)
                                                                           AS gross_sales,
        ROUND(COALESCE(ABS(SUM(total_amount) FILTER (WHERE transaction_type = 'CANCELLATION')), 0), 2)
                                                                           AS refunds,
        ROUND(COALESCE(SUM(total_amount), 0), 2)                           AS net_revenue
    FROM sales_transactions
    GROUP BY DATE_TRUNC('month', transaction_date)
)
SELECT
    sales_month,
    year_month,
    total_line_items,
    sale_lines,
    cancellation_lines,
    sale_invoices,
    active_identified_customers,
    gross_units_sold,
    net_units_sold,
    gross_sales,
    refunds,
    net_revenue,
    ROUND(gross_sales / NULLIF(sale_invoices, 0), 2)                       AS avg_order_value,
    ROUND(100.0 * refunds / NULLIF(gross_sales, 0), 2)                     AS refund_rate_pct,
    ROUND(net_revenue - LAG(net_revenue) OVER (ORDER BY sales_month), 2)   AS mom_net_revenue_change,
    ROUND(
        100.0 * (net_revenue - LAG(net_revenue) OVER (ORDER BY sales_month))
        / NULLIF(LAG(net_revenue) OVER (ORDER BY sales_month), 0),
        2
    )                                                                      AS mom_net_revenue_growth_pct
FROM monthly_agg
ORDER BY sales_month;
