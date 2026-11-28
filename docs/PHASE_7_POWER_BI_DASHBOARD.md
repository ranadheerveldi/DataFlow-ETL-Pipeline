# Phase 7: Power BI Dashboard Design, Data Model, DAX & Implementation Guide

## 1. Power BI Environment Assessment & Honest Limitation

- **Detected Installation**: `Microsoft.MicrosoftPowerBIDesktop` (`Version 2.160.1151.0`, x64 Microsoft Store package) is installed on Windows 11 (`PBIDesktop.exe` / `msmdsrv.exe`); `pbi-tools` is not installed.
- **Why `.pbix` and Screenshots Are Not Auto-Generated Here**:
  1. A `.pbix` file embeds a proprietary compressed Analysis Services VertiPaq `DataModel` binary archive that cannot be validly synthesized outside Power BI Desktop without creating a broken or misleading substitute.
  2. `PBIDesktop.exe` is an interactive GUI application with no headless CLI build/export mode, and connecting to `dataflow_dw` requires interactive credential entry for `dataflow_user` (which must not be automated with hardcoded secrets).
- **What Is Delivered & Live-Verified**:
  - Read-only Star Schema source queries in [`powerbi/queries/`](../powerbi/queries/) validated against `dataflow_dw` (`535,303` fact rows, `0` orphan joins).
  - Parameterized Power Query (M) scripts in [`powerbi/power_query_m_scripts.pq`](../powerbi/power_query_m_scripts.pq).
  - Copy-paste-ready DAX Measure Library in [`powerbi/dax_measures.dax`](../powerbi/dax_measures.dax).
  - Exact benchmark numbers (below) verified directly from PostgreSQL 18.4 so you can cross-check every Power BI visual to the penny after saving `DataFlow_Sales_Dashboard.pbix`.

---

## 2. Star Schema Data Model

```mermaid
erDiagram
    dim_date ||--o{ fact_sales_transactions : "date_key (1:*)"
    dim_products ||--o{ fact_sales_transactions : "product_key (1:*)"
    dim_customers ||--o{ fact_sales_transactions : "customer_key (1:*, NULLs kept)"

    fact_sales_transactions {
        varchar transaction_id PK
        varchar invoice_no
        varchar product_key FK "UPPER(TRIM(stock_code))"
        varchar raw_stock_code "Original case from source"
        varchar customer_key FK "Nullable (133,699 guest rows)"
        varchar raw_customer_id "Original customer_id from source"
        varchar transaction_type "SALE | CANCELLATION"
        int quantity "Positive for SALE, Negative for CANCELLATION"
        numeric unit_price
        numeric total_amount
        date date_key FK
        date sales_month
        boolean is_partial_month "TRUE for Dec 2011"
        varchar country
        varchar region
        boolean is_unidentified_customer
        varchar customer_segment "Identified Customer | Unidentified / Guest (NULL CustomerID)"
        boolean is_zero_unit_price
    }

    dim_products {
        varchar product_key PK "UPPER(TRIM(stock_code)) - 3,845 unique SKUs"
        varchar stock_code "Canonical display SKU"
        text product_description
        varchar product_category
        boolean is_merchandise "FALSE for fees/postage/adjustments"
        varchar sku_classification
        numeric latest_unit_price
        text source_stock_codes "Audit trail of case variants"
        int source_variant_count "1 or 2"
    }

    dim_customers {
        varchar customer_key PK "NULLIF(UPPER(TRIM(customer_id)), '') - 4,372 unique"
        varchar customer_id "Display customer ID"
        varchar country
        varchar region
        timestamp first_seen_at
        timestamp last_seen_at
        int active_tenure_days
        int lifetime_sale_orders
        int lifetime_cancellation_orders
        varchar frequency_tier
    }

    dim_date {
        date date_key PK "Mark as Date Table"
        int year
        int quarter_num
        varchar year_quarter
        int month_num
        varchar month_short
        varchar year_month
        int year_month_sort
        date month_start_date
        int iso_day_of_week
        varchar day_name
        boolean is_weekend
        boolean is_partial_month
    }
```

### Critical Modeling Settings in Power BI Desktop
1. **Mark as Date Table**: Right-click `dim_date` → *Mark as date table* → select `date_key`.
2. **Sort By Column**: Select `dim_date[year_month]` → *Sort by column* → `dim_date[year_month_sort]`; select `dim_date[day_name]` → `dim_date[iso_day_of_week]`; select `dim_date[month_short]` → `dim_date[month_num]`.
3. **Preserve `NULL` Guest Customers**: Keep the `dim_customers[customer_key] (1) -> fact_sales_transactions[customer_key] (*)` relationship **Single-direction (`1:*`)** and do **not** check *Assume referential integrity* if switching to DirectQuery, ensuring the `133,699` unidentified/guest rows (`1,469,611.65` net revenue) remain visible in `fact_sales_transactions`.
4. **Partial December 2011 Handling**: `dim_date[is_partial_month]` and `fact_sales_transactions[is_partial_month]` flag `2011-12` (data covers `2011-12-01` through `2011-12-09` only). Include `[Partial Month Warning Note]` as a dynamic banner card on trend pages and add `is_partial_month` as a visual/page filter toggle.
5. **Non-Merchandise SKU Handling**: `dim_products[is_merchandise]` isolates non-merchandise SKUs (`POST`, `DOT`, `M`, `D`, `BANK CHARGES`, `CRUK`, `AMAZONFEE`, `S`, `B`, `C2`, plus `Fees & Adjustments`) so Product rankings exclude fees/postage while Executive Totals still reconcile to `9,748,131.07`.
6. **Case-Insensitive Product Key Normalization**: PostgreSQL is case-sensitive and stores `3,957` `products.stock_code` rows, including `112` lowercase/uppercase pairs of the same SKU (e.g., `72801c` / `72801C`, `85123a` / `85123A`, `m` / `M`). Because Power BI VertiPaq is case-insensitive, both `dim_products` and `fact_sales_transactions` normalize `UPPER(TRIM(stock_code)) AS product_key` (`3,845` canonical SKUs, `0` collisions, `0` unmatched fact rows) while retaining `raw_stock_code` on the fact table and `source_stock_codes` on `dim_products`. Connect **`dim_products[product_key]` (`1`) → `fact_sales_transactions[product_key]` (`*`)**.
7. **Keep `pipeline_audit_summary` Disconnected**: Confirm in **Model view** that `pipeline_audit_summary` has **no relationship** to `fact_sales_transactions` (delete any auto-detected `batch_id` relationship if Power BI created one).

---

## 3. Verified Reconciliation & Benchmark Values (`dataflow_dw`)

All values below were queried directly in read-only mode against `dataflow_dw` (`535,303` rows):

### Overall & Merchandise Reconciliation
| Metric / DAX Measure | Verified Benchmark |
| :--- | ---: |
| `[Gross Sales]` | `10,642,110.80` |
| `[Total Refunds]` | `893,979.73` |
| `[Net Revenue]` (`Gross - Refunds`) | **`9,748,131.07`** |
| `[Refund Rate %]` | `8.40%` |
| `[Total Sale Invoices]` | `20,726` |
| `[Total Cancellation Invoices]` | `3,836` |
| `[Average Order Value (AOV)]` | `513.47` |
| `[Gross Units Sold]` / `[Cancelled Units]` / `[Net Units Sold]` | `5,645,017` / `275,560` / `5,369,457` |
| `[Merchandise Net Revenue]` (`532,399` lines) | `9,772,003.97` |
| `[Non-Merchandise Net Impact]` (`2,904` lines) | `-23,872.90` |
| `[Identified Customer Net Revenue]` (`4,372` customers) | `8,278,519.42` (`84.92%`) |
| `[Unidentified Customer Net Revenue]` (`133,699` lines) | `1,469,611.65` (`15.08%`) |
| `[Zero Unit Price Line Items]` | `1,174` |

### Top 10 Merchandise Products (`dim_products[is_merchandise] = TRUE`)
| Rank | By Net Revenue (`StockCode` — Description) | Net Revenue | By Net Units Sold (`StockCode` — Description) | Net Units |
| :---: | :--- | ---: | :--- | ---: |
| 1 | `22423` — REGENCY CAKESTAND 3 TIER | `164,459.49` | `22197` — POPCORN HOLDER | `56,427` |
| 2 | `85123A` — CREAM HANGING HEART T-LIGHT HOLDER | `99,790.93` | `84077` — WORLD WAR 2 GLIDERS ASSTD DESIGNS | `53,751` |
| 3 | `47566` — PARTY BUNTING | `98,243.88` | `85099B` — JUMBO BAG RED RETROSPOT | `47,260` |
| 4 | `85099B` — JUMBO BAG RED RETROSPOT | `92,175.79` | `85123A` — CREAM HANGING HEART T-LIGHT HOLDER | `39,359` |
| 5 | `23084` — RABBIT NIGHT LIGHT | `66,661.63` | `84879` — ASSORTED COLOUR BIRD ORNAMENT | `36,282` |
| 6 | `22086` — PAPER CHAIN KIT 50'S CHRISTMAS | `63,715.24` | `21212` — PACK OF 72 RETROSPOT CAKE CASES | `36,016` |
| 7 | `84879` — ASSORTED COLOUR BIRD ORNAMENT | `58,792.42` | `23084` — RABBIT NIGHT LIGHT | `31,565` |
| 8 | `79321` — CHILLI LIGHTS | `53,746.66` | `22492` — MINI PAINT SET VINTAGE | `26,437` |
| 9 | `22502` — PICNIC BASKET WICKER SMALL | `51,023.52` | `22616` — PACK OF 12 LONDON TISSUES | `26,299` |
| 10 | `22197` — POPCORN HOLDER | `50,967.92` | `21977` — PACK OF 60 PINK PAISLEY CAKE CASES | `24,719` |

---

## 4. Dashboard 4-Page Visual Blueprint

### Page 1 — Executive Overview
- **Top KPI Card Row**: `[Gross Sales]`, `[Total Refunds]`, `[Net Revenue]`, `[Refund Rate %]`, `[Total Sale Invoices]`, `[Average Order Value (AOV)]`.
- **Visual 1 (Line & Clustered Column Chart)**: `dim_date[year_month]` on X-axis; `[Gross Sales]` & `[Total Refunds]` columns; `[Net Revenue]` line.
- **Visual 2 (Stacked Bar / Waterfall)**: `[Merchandise Net Revenue]` vs `[Non-Merchandise Net Impact]` & `[Identified Customer Net Revenue]` vs `[Unidentified Customer Net Revenue]`.
- **Visual 3 (Banner Card)**: `[Partial Month Warning Note]` + `pipeline_audit_summary[executed_at]` data freshness indicator.
- **Slicers**: `dim_date[year_month]`, `fact_sales_transactions[region]`, `dim_products[is_merchandise]`.

### Page 2 — Sales Performance
- **Visual 1 (Combo Chart)**: Monthly `[Net Revenue]` and `[MoM Net Revenue Growth % (Full Months Only)]` (with `dim_date[is_partial_month]` visual indicator).
- **Visual 2 (Filled Map / Horizontal Bar)**: `fact_sales_transactions[country]` by `[Net Revenue]` (top country: `United Kingdom` at `84.01%`).
- **Visual 3 (Matrix)**: `region` → `country` with `[Sale Invoices]`, `[Gross Sales]`, `[Total Refunds]`, `[Net Revenue]`, `[Net Revenue Share %]`, `[Average Order Value (AOV)]`.
- **Visual 4 (Line Chart)**: Daily `[Net Revenue]` + `[Rolling 7D Avg Net Revenue]` and `[Total Sale Invoices]` vs `[Total Cancellation Invoices]`.

### Page 3 — Product Analytics
- **Page Filter**: `dim_products[is_merchandise] = TRUE` (with a visible slicer allowing toggle to `All SKUs` when auditing postage/fee impacts).
- **Visual 1 (Clustered Bar)**: Top 10 Products by `[Net Revenue]` (Top N filter using `[Net Revenue]`, benchmark #1: `22423` at `164,459.49`).
- **Visual 2 (Clustered Bar)**: Top 10 Products by `[Net Units Sold]` (Top N filter using `[Net Units Sold]`, benchmark #1: `22197` at `56,427` units).
- **Visual 3 (Treemap / Matrix)**: `dim_products[product_category]` showing `[Net Revenue]`, `[Net Units Sold]`, `[Total Refunds]`, and `[Net Revenue Share %]`.

### Page 4 — Customer & Refund Analytics
- **Visual 1 (Donut Chart + KPI Cards)**: `fact_sales_transactions[customer_segment]` on Legend with `[Net Revenue]` (Identified `84.92%` vs Unidentified / Guest `15.08%`) plus `[Identified Customer Net Revenue]` and `[Unidentified Customer Net Revenue]` KPI cards.
- **Visual 2 (Clustered Column Chart)**: `dim_customers[frequency_tier]` on X-axis (`11+ Orders (VIP / Wholesale)` `4,216,460.83`, `4-10 Orders` `2,433,724.86`, `2-3 Orders` `1,119,901.33`, `1 Order` `518,843.64`) with `[Net Revenue]` & `[Identified Customer Count]`.
- **Visual 3 (Table)**: Top 20 Identified Customers (`customer_id`, `country`, `frequency_tier`, `[Total Sale Invoices]`, `[Gross Sales]`, `[Total Refunds]`, `[Net Revenue]`, `[Average Order Value (AOV)]`).
- **Visual 4 (Line + Bar)**: Monthly `[Refund Rate %]` trend & Top 10 Refunded SKUs by `[Total Refunds]` (showing `is_merchandise` badge so `AMAZONFEE` and `M` stand out clearly from product returns like `23843`).

---

## 5. Step-by-Step Build & Verification Steps in Power BI Desktop

1. Launch **Power BI Desktop** (`Start Menu → Power BI Desktop`).
2. Go to **Home → Transform data → Manage Parameters → New Parameter** and create:
   - `PgHost` (`Text`, Current Value: `localhost`)
   - `PgDatabase` (`Text`, Current Value: `dataflow_dw`)
3. For each query in [`powerbi/power_query_m_scripts.pq`](../powerbi/power_query_m_scripts.pq) (`fact_sales_transactions`, `dim_products`, `dim_customers`, `dim_date`, `pipeline_audit_summary`), choose **New Source → Blank Query → Advanced Editor**, paste the M script, and authenticate once with **Database → `dataflow_user`** credentials. (If localhost PostgreSQL 18.4 does not use SSL, open **File → Options and settings → Data source settings → Edit Permissions** and uncheck **Encrypt connections**.)
4. Click **Close & Apply** (Import mode), configure relationships & `Mark as date table` as specified in Section 2.
5. Create a dedicated `_Measures` table (**Enter Data** → blank table) and add the measures from [`powerbi/dax_measures.dax`](../powerbi/dax_measures.dax).
6. Build the 4 pages using Section 4's layout and verify Page 1 KPI cards match Section 3 exactly (`Net Revenue = 9,748,131.07`, `Gross Sales = 10,642,110.80`, `Total Refunds = 893,979.73`).
7. Save the workbook as `powerbi/DataFlow_Sales_Dashboard.pbix` and export screenshots into `docs/screenshots/` for your placement portfolio.
