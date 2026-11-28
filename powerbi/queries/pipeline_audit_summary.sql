-- ==============================================================================
-- Power BI Governance Table: pipeline_audit_summary
-- Source Database: dataflow_dw (Read-Only SELECT)
-- Purpose: Exposes ETL batch freshness, DQ gate status, and row reconciliation
--          for optional dashboard footer / data-freshness KPI cards.
-- ==============================================================================

SELECT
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
ORDER BY executed_at DESC, audit_id DESC;
