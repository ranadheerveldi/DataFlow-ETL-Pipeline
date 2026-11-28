# Phase 6: PostgreSQL SQL Analytics (`sql/analytics/`)

All analytical queries in `sql/analytics/` are **strictly read-only (`SELECT` / `WITH ... SELECT`)** against `dataflow_dw` (`localhost:5432`) and are designed for direct execution in `psql` as well as Power BI integration.

---

## 1. Warehouse Schema Used

Queries operate on the normalized star-like tables in [`sql/schema.sql`](../sql/schema.sql):

- **`sales_transactions`** *(535,303 rows; grain: one unique `transaction_id` per invoice line item)*:
  - Keys & lineage: `transaction_id` (PK), `invoice_no`, `stock_code` (FK → `products`), `customer_id` (nullable FK → `customers`), `line_sequence`, `batch_id`.
  - Classification & flags: `transaction_type` (`'SALE'` or `'CANCELLATION'`), `is_unidentified_customer`, `is_zero_unit_price`.
  - Measures: `quantity` (`> 0` for `SALE`, `< 0` for `CANCELLATION`), `unit_price` (`NUMERIC(12,4)`), `total_amount` (`NUMERIC(14,4)`).
  - Dimensions / attributes: `transaction_date` (`TIMESTAMP`), `country`, `region`, `description`.
- **`products`** *(3,957 rows; PK: `stock_code`)*: `description`, `product_category`, `latest_unit_price`.
- **`customers`** *(4,372 identified rows; PK: `customer_id`)*: `country`, `region`, `first_seen_at`, `last_seen_at`.

### Analytical Design Safeguards
- **No Double-Counting**: `products.stock_code` and `customers.customer_id` are primary keys, so joins from `sales_transactions` are strictly many-to-one (`N:1`). Order counts and AOV use `COUNT(DISTINCT invoice_no) FILTER (WHERE transaction_type = 'SALE')`.
- **Cancellations & Refunds**: `CANCELLATION` rows carry negative `quantity` and negative `total_amount`. Gross sales filter `transaction_type = 'SALE'`, refunds compute `ABS(SUM(total_amount)) FILTER (WHERE transaction_type = 'CANCELLATION')`, and net revenue sums `total_amount` across all rows.
- **`NULL CustomerID` Handling**: Unidentified/guest transactions (`133,699` lines) are segmented explicitly in customer analytics and excluded from identified-customer rankings (`INNER JOIN customers`).

---

## 2. Analytics File Catalog & Verified Results

| File | Analytical Scope | Verified Key Findings (`dataflow_dw`) |
| :--- | :--- | :--- |
| [`01_business_kpis.sql`](../sql/analytics/01_business_kpis.sql) | Executive KPI summary | Gross sales `10,642,110.80` (`20,726` sale invoices); Refunds `893,979.73` (`8.40%` refund rate); Net revenue `9,748,131.07`; AOV `513.47`; Guest net revenue `1,469,611.65` (`133,699` lines); Zero-price lines `1,174`. |
| [`02_monthly_sales_trends.sql`](../sql/analytics/02_monthly_sales_trends.sql) | Monthly revenue, refunds, AOV & MoM growth | 13 months (`2010-12` to `2011-12`); Peak month `2011-11` (`1,456,145.80` net revenue, `2,884` sale invoices); `2011-12` covers partial month (`2011-12-01` to `2011-12-09`). |
| [`03_country_performance.sql`](../sql/analytics/03_country_performance.sql) | Country & region revenue share (`38` countries) | Top markets: `United Kingdom` (`8,189,252.30`, `84.01%`), `Netherlands` (`284,661.54`, `2.92%`), `EIRE` (`262,993.38`, `2.70%`), `Germany` (`221,509.47`, `2.27%`), `France` (`197,317.11`, `2.02%`). |
| [`04_top_products.sql`](../sql/analytics/04_top_products.sql) | Top 10 products by net revenue & by net units | Top by net revenue: `DOT` (`206,245.48`), `22423` (`164,459.49`), `47566` (`98,243.88`), `85123A` (`97,838.45`), `85099B` (`92,175.79`). |
| [`05_customer_behaviour.sql`](../sql/analytics/05_customer_behaviour.sql) | Guest vs identified split, top 20 customers & frequency tiers | Identified customers (`4,372`) generate `8,278,519.42` (`84.92%`); `337` VIP (`11+` orders) account for `4,216,460.83`; Top customer `14646` (`279,489.02`, `74` sale orders). |
| [`06_cancellation_refund_analysis.sql`](../sql/analytics/06_cancellation_refund_analysis.sql) | Monthly refund trend, top refunded SKUs & countries | `9,251` cancellation lines (`3,836` invoices, `275,560` returned units); Highest refund SKUs: `AMAZONFEE` (`235,281.59`), `23843` (`168,469.60`), `M` (`146,784.46`). |
| [`07_quantity_and_transaction_trends.sql`](../sql/analytics/07_quantity_and_transaction_trends.sql) | Daily 7-day rolling revenue (`305` days), day-of-week & category rollups | Top merchandise categories: `General Merchandise` (`4,677,097.12`), `Home Decor` (`1,453,371.02`), `Bags & Accessories` (`1,115,062.03`); `Fees & Adjustments` net `-41,920.96`. |

---

## 3. How to Execute (Read-Only)

Run any script against `dataflow_dw` via `psql` using a read-only session option:

```powershell
cd D:\LPU\data_engineering_projects\DataFlow_ETL_Pipeline
$env:PGOPTIONS = "-c default_transaction_read_only=on"
& "C:\Program Files\PostgreSQL\18\bin\psql.exe" -h localhost -p 5432 -U dataflow_user -d dataflow_dw -f sql/analytics/01_business_kpis.sql
```

### Power BI Integration Notes
- Connect Power BI Desktop to `localhost:5432` / `dataflow_dw` (`dataflow_user`) via the native PostgreSQL connector.
- Import `sales_transactions`, `products`, and `customers` as a Star Schema (keeping `sales_transactions[customer_id] -> customers[customer_id]` single-direction so `NULL` guest rows remain visible), or paste any of the `sql/analytics/*.sql` queries directly into Power BI's SQL statement box for pre-aggregated trend tables.

---

## 4. Known Data Limitations
1. **Partial Final Month**: Latest timestamp is `2011-12-09 12:50:00`, so December 2011 shows a steep MoM drop (`-70.28%`) due to incomplete calendar coverage (9 days vs 30 days in November).
2. **Non-Merchandise SKUs**: `DOT` (`DOTCOM POSTAGE`), `POST` (`POSTAGE`), `M` (`Manual`), and `AMAZONFEE` appear in product rankings because they are recorded as `StockCode` entries in the raw UCI dataset (grouped under `product_category = 'Fees & Adjustments'`).
3. **Currency**: Source prices in UCI Online Retail are denominated in GBP (`£`) without an explicit currency column.
