# DataFlow Data Quality Report - `airflow_20261128_0fc03765`

- **Overall DQ Status**: **PASSED**
- **Checks Passed / Failed**: `15 / 0` (Total `15`)

## 1. Pipeline Row & Business Exception Summary

| Metric | Count | Classification |
| :--- | ---: | :--- |
| Total Source Rows | 541,909 | Extracted Input |
| Accepted Warehouse Rows | 535,303 | Validated Output |
| Valid Sales (`SALE`) | 526,052 | Standard Sales |
| Cancellations (`CANCELLATION`) | 9,251 | Business Exception (Preserved) |
| Unidentified Customers (`CustomerID IS NULL`) | 133,699 | Business Exception (Preserved) |
| Zero Unit Price (`unit_price = 0`) | 1,174 | Business Exception (Preserved) |
| Exact Duplicates (`EXACT_DUPLICATE`) | 5,268 | Quarantined |
| Total Quarantined Rows | 6,606 | Rejected / Isolated |

## 2. Quarantine Breakdown by Rejection Reason

| Rejection Reason | Record Count |
| :--- | ---: |
| `EXACT_DUPLICATE` | 5,268 |
| `INVALID_SALE_QUANTITY` | 1,336 |
| `NEGATIVE_UNIT_PRICE` | 2 |

## 3. Data Quality Rule Evaluations

| Rule ID | Category | Status | Failed Records | Details |
| :--- | :--- | :---: | ---: | :--- |
| `TX_ID_NOT_NULL` | Transaction ID | **PASSED** | 0 | Null or blank transaction_id rows: 0 |
| `TX_ID_UNIQUE` | Transaction ID | **PASSED** | 0 | Duplicate key groups: 0, excess duplicate rows: 0 |
| `CUSTOMER_ID_FORMAT` | Customer ID | **PASSED** | 0 | Invalid non-null customer_id rows: 0; unidentified NULL customer_id rows preserved: 133,699 |
| `TRANSACTION_TYPE_SUPPORTED` | Transaction Classification | **PASSED** | 0 | Unsupported transaction_type rows: 0 |
| `SALE_QUANTITY_POSITIVE` | Transaction Classification | **PASSED** | 0 | SALE rows with quantity <= 0: 0 |
| `CANCELLATION_QUANTITY_NEGATIVE` | Transaction Classification | **PASSED** | 0 | CANCELLATION rows with quantity >= 0: 0 |
| `UNIT_PRICE_NON_NEGATIVE` | Unit Price | **PASSED** | 0 | Negative unit_price rows: 0; zero-price rows preserved: 1,174 |
| `TRANSACTION_DATE_VALID` | Transaction Date | **PASSED** | 0 | timestamp_dtype=True, invalid/null dates: 0 |
| `TOTAL_AMOUNT_MATCH` | Financial Calculation | **PASSED** | 0 | Arithmetic mismatch rows: 0 |
| `REQUIRED_SOURCE_FIELDS` | Referential & Source Integrity | **PASSED** | 0 | Rows missing required source fields: 0 |
| `SOURCE_FILE_PRESENT` | Referential & Source Integrity | **PASSED** | 0 | Rows missing source_file: 0 |
| `SOURCE_ROW_NUM_VALID` | Referential & Source Integrity | **PASSED** | 0 | Rows with invalid source_row_num: 0 |
| `BATCH_ID_PRESENT` | Referential & Source Integrity | **PASSED** | 0 | Rows missing batch_id: 0 |
| `QUARANTINE_REASON_PRESENT` | Quarantine Integrity | **PASSED** | 0 | Quarantined rows missing rejection_reason: 0 |
| `ROW_COUNT_RECONCILIATION` | Quarantine Integrity | **PASSED** | 0 | accepted (535,303) + quarantined (6,606) = 541,909 vs manifest source rows (541,909) |
