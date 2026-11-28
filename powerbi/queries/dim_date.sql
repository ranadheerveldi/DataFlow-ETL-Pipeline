-- ==============================================================================
-- Power BI Star Schema Dimension: dim_date
-- Source Database: dataflow_dw (Read-Only SELECT)
-- Grain: 1 row per calendar day covering dataset bounds (2010-12-01..2011-12-31)
-- Notes:
--   - Mark date_key as the Date Table column in Power BI Desktop.
--   - Includes is_partial_month = TRUE for December 2011 (data ends 2011-12-09).
-- ==============================================================================

SELECT
    d::DATE                                                                AS date_key,
    EXTRACT(YEAR FROM d)::INTEGER                                          AS year,
    EXTRACT(QUARTER FROM d)::INTEGER                                       AS quarter_num,
    'Q' || EXTRACT(QUARTER FROM d)::TEXT || ' ' || EXTRACT(YEAR FROM d)::TEXT
                                                                           AS year_quarter,
    EXTRACT(MONTH FROM d)::INTEGER                                         AS month_num,
    TO_CHAR(d, 'Mon')                                                      AS month_short,
    TO_CHAR(d, 'FMMonth')                                                  AS month_name,
    TO_CHAR(d, 'YYYY-MM')                                                  AS year_month,
    (EXTRACT(YEAR FROM d)::INTEGER * 100 + EXTRACT(MONTH FROM d)::INTEGER) AS year_month_sort,
    DATE_TRUNC('month', d)::DATE                                           AS month_start_date,
    EXTRACT(ISODOW FROM d)::INTEGER                                        AS iso_day_of_week,
    TO_CHAR(d, 'FMDay')                                                    AS day_name,
    (EXTRACT(ISODOW FROM d) IN (6, 7))                                     AS is_weekend,
    (DATE_TRUNC('month', d)::DATE = DATE '2011-12-01')                     AS is_partial_month
FROM GENERATE_SERIES(DATE '2010-12-01', DATE '2011-12-31', INTERVAL '1 day') AS gs(d)
ORDER BY date_key;
