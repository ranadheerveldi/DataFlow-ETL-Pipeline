-- ==============================================================================
-- Power BI Star Schema Dimension: dim_products
-- Source Database: dataflow_dw (Read-Only SELECT)
-- Grain: 1 row per unique canonical product_key = UPPER(TRIM(stock_code))
--        (3,845 canonical SKUs consolidating 112 mixed-case SKU pairs from
--         3,957 case-sensitive PostgreSQL rows; prevents VertiPaq case-insensitive
--         1:* relationship collisions such as '72801c' vs '72801C' and 'm' vs 'M')
-- Notes:
--   - Deterministic canonical attribute selection prioritizes valid product
--     descriptions (excluding NULL / 'amazon' / 'check' / '?' placeholders),
--     positive unit prices, higher transaction volume, and uppercase SKU form.
--   - Preserves source_stock_codes and source_variant_count for lineage/audit.
--   - Classifies non-merchandise SKUs (postage, carriage, fees, discounts,
--     manual adjustments, bad debt, samples) via is_merchandise = FALSE so
--     merchandise rankings can exclude them without dropping financial rows.
-- ==============================================================================

WITH fact_sku_stats AS (
    SELECT
        st.stock_code,
        COUNT(*) AS tx_count
    FROM sales_transactions st
    GROUP BY st.stock_code
),
sku_variants AS (
    SELECT
        UPPER(TRIM(p.stock_code))                                              AS product_key,
        STRING_AGG(DISTINCT p.stock_code, ', ' ORDER BY p.stock_code)          AS source_stock_codes,
        COUNT(*)::INTEGER                                                      AS source_variant_count
    FROM products p
    GROUP BY UPPER(TRIM(p.stock_code))
),
ranked_products AS (
    SELECT
        UPPER(TRIM(p.stock_code))                                              AS product_key,
        p.stock_code,
        p.description,
        p.product_category,
        p.latest_unit_price,
        ROW_NUMBER() OVER (
            PARTITION BY UPPER(TRIM(p.stock_code))
            ORDER BY
                CASE
                    WHEN p.description IS NOT NULL
                     AND TRIM(p.description) <> ''
                     AND LOWER(TRIM(p.description)) NOT IN ('amazon', 'check', '?')
                    THEN 0
                    ELSE 1
                END ASC,
                CASE WHEN p.latest_unit_price > 0 THEN 0 ELSE 1 END ASC,
                COALESCE(fs.tx_count, 0) DESC,
                CASE WHEN p.stock_code = UPPER(TRIM(p.stock_code)) THEN 0 ELSE 1 END ASC,
                p.stock_code ASC
        ) AS rn
    FROM products p
    LEFT JOIN fact_sku_stats fs ON fs.stock_code = p.stock_code
)
SELECT
    rp.product_key,
    rp.product_key                                                             AS stock_code,
    COALESCE(rp.description, 'Unspecified Product')                            AS product_description,
    rp.product_category,
    CASE
        WHEN rp.product_key IN (
            'POST', 'DOT', 'M', 'D', 'BANK CHARGES',
            'CRUK', 'AMAZONFEE', 'S', 'B', 'C2'
        )
        OR rp.product_category = 'Fees & Adjustments'
        THEN FALSE
        ELSE TRUE
    END                                                                        AS is_merchandise,
    CASE
        WHEN rp.product_key IN (
            'POST', 'DOT', 'M', 'D', 'BANK CHARGES',
            'CRUK', 'AMAZONFEE', 'S', 'B', 'C2'
        )
        OR rp.product_category = 'Fees & Adjustments'
        THEN 'Non-Merchandise (Fee / Postage / Adjustment)'
        ELSE 'Merchandise SKU'
    END                                                                        AS sku_classification,
    rp.latest_unit_price,
    sv.source_stock_codes,
    sv.source_variant_count
FROM ranked_products rp
JOIN sku_variants sv ON sv.product_key = rp.product_key
WHERE rp.rn = 1
ORDER BY rp.product_key;
