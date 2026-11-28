-- ==============================================================================
-- DataFlow Analytics 03: Country & Region Sales Performance
-- Database: dataflow_dw (Read-Only SELECT)
-- Purpose: Evaluates geographic revenue, refunds, orders, and customer reach
--          without double-counting transactions (1:N-safe fact aggregation).
-- ==============================================================================

WITH country_stats AS (
    SELECT
        st.region,
        st.country,
        COUNT(*)                                                           AS total_line_items,
        COUNT(DISTINCT st.invoice_no) FILTER (WHERE st.transaction_type = 'SALE')
                                                                           AS sale_invoices,
        COUNT(DISTINCT st.invoice_no) FILTER (WHERE st.transaction_type = 'CANCELLATION')
                                                                           AS cancellation_invoices,
        COUNT(DISTINCT st.customer_id)                                     AS identified_customers,
        COUNT(*) FILTER (WHERE st.is_unidentified_customer)                AS unidentified_customer_lines,
        COALESCE(SUM(st.quantity) FILTER (WHERE st.transaction_type = 'SALE'), 0)
                                                                           AS gross_units_sold,
        COALESCE(SUM(st.quantity), 0)                                      AS net_units_sold,
        ROUND(COALESCE(SUM(st.total_amount) FILTER (WHERE st.transaction_type = 'SALE'), 0), 2)
                                                                           AS gross_sales,
        ROUND(COALESCE(ABS(SUM(st.total_amount) FILTER (WHERE st.transaction_type = 'CANCELLATION')), 0), 2)
                                                                           AS refunds,
        ROUND(COALESCE(SUM(st.total_amount), 0), 2)                        AS net_revenue
    FROM sales_transactions st
    GROUP BY st.region, st.country
)
SELECT
    region,
    country,
    total_line_items,
    sale_invoices,
    cancellation_invoices,
    identified_customers,
    unidentified_customer_lines,
    gross_units_sold,
    net_units_sold,
    gross_sales,
    refunds,
    net_revenue,
    ROUND(100.0 * net_revenue / NULLIF(SUM(net_revenue) OVER (), 0), 2)    AS net_revenue_share_pct,
    ROUND(gross_sales / NULLIF(sale_invoices, 0), 2)                       AS avg_order_value
FROM country_stats
ORDER BY net_revenue DESC;
