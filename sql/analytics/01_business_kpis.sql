-- ==============================================================================
-- DataFlow Analytics 01: Executive Business KPIs
-- Database: dataflow_dw (Read-Only SELECT)
-- Purpose: Reconciles gross sales, cancellation refunds, net revenue,
--          transaction counts, average order value, and business exceptions.
-- ==============================================================================

-- 1A. Overall Executive Revenue & Transaction KPIs
SELECT
    COUNT(*)                                                               AS total_line_items,
    COUNT(*) FILTER (WHERE transaction_type = 'SALE')                      AS sale_line_items,
    COUNT(*) FILTER (WHERE transaction_type = 'CANCELLATION')              AS cancellation_line_items,
    COUNT(DISTINCT invoice_no) FILTER (WHERE transaction_type = 'SALE')    AS distinct_sale_invoices,
    COUNT(DISTINCT invoice_no)
        FILTER (WHERE transaction_type = 'CANCELLATION')                   AS distinct_cancellation_invoices,
    COUNT(DISTINCT customer_id)                                            AS identified_customers,
    COUNT(DISTINCT stock_code)                                             AS active_products,

    -- Quantities
    COALESCE(SUM(quantity) FILTER (WHERE transaction_type = 'SALE'), 0)    AS gross_units_sold,
    COALESCE(ABS(SUM(quantity) FILTER (WHERE transaction_type = 'CANCELLATION')), 0)
                                                                           AS cancelled_units,
    COALESCE(SUM(quantity), 0)                                             AS net_units_sold,

    -- Financial Reconciliation (CANCELLATION total_amount is stored negative)
    ROUND(COALESCE(SUM(total_amount) FILTER (WHERE transaction_type = 'SALE'), 0), 2)
                                                                           AS gross_sales_revenue,
    ROUND(COALESCE(SUM(total_amount) FILTER (WHERE transaction_type = 'CANCELLATION'), 0), 2)
                                                                           AS cancellation_impact,
    ROUND(COALESCE(ABS(SUM(total_amount) FILTER (WHERE transaction_type = 'CANCELLATION')), 0), 2)
                                                                           AS total_refund_amount,
    ROUND(COALESCE(SUM(total_amount), 0), 2)                               AS net_revenue,

    -- Refund Rate & Average Order Value (AOV across distinct SALE invoices)
    ROUND(
        100.0 * COALESCE(ABS(SUM(total_amount) FILTER (WHERE transaction_type = 'CANCELLATION')), 0)
        / NULLIF(SUM(total_amount) FILTER (WHERE transaction_type = 'SALE'), 0),
        2
    )                                                                      AS refund_rate_pct,
    ROUND(
        COALESCE(SUM(total_amount) FILTER (WHERE transaction_type = 'SALE'), 0)
        / NULLIF(COUNT(DISTINCT invoice_no) FILTER (WHERE transaction_type = 'SALE'), 0),
        2
    )                                                                      AS avg_sale_order_value,

    -- Business Exception Visibility (Preserved in Warehouse)
    COUNT(*) FILTER (WHERE is_unidentified_customer)                       AS unidentified_customer_lines,
    ROUND(
        COALESCE(SUM(total_amount) FILTER (WHERE is_unidentified_customer), 0),
        2
    )                                                                      AS unidentified_customer_net_revenue,
    ROUND(
        COALESCE(SUM(total_amount) FILTER (WHERE NOT is_unidentified_customer), 0),
        2
    )                                                                      AS identified_customer_net_revenue,
    COUNT(*) FILTER (WHERE is_zero_unit_price)                             AS zero_unit_price_lines,
    MIN(transaction_date)                                                  AS earliest_transaction_at,
    MAX(transaction_date)                                                  AS latest_transaction_at
FROM sales_transactions;
